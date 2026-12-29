"""The crew subprocess's run: set up, build the crew, run it, close the loop.

``process_executor.run_crew_in_process`` is what the parent spawns. It reads
the payload and owns the process (signals, stdout, the FAILED result); this
module is the part around the crew itself:

1. Before the loop: the engine's context-window table and the run's tenant.
2. ``prepare_and_run``, on the child's event loop: open the database, load the
   workspace configuration and MLflow, build the tools and the crew, install
   the run's hooks, wire memory, run the crew, then announce and tear down.
3. ``close_run_loop``: finish the database work on the loop, then close it.

Subsystem imports stay inside the functions, as they were in the entry point:
the child imports them when it reaches the step, and the unit tests stub some
of them (``src.core.events`` among them) in ``sys.modules`` while they run.
"""

from __future__ import annotations

import asyncio
import logging
import os
import warnings
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Optional, Protocol

from src.services.execution.child_run import (
    announce_early,
    drain_run_memory,
    start_log_writer,
)

if TYPE_CHECKING:
    from opentelemetry.sdk.trace import TracerProvider
    from sqlalchemy.ext.asyncio import AsyncSession

    from src.schemas.databricks_config import DatabricksConfigResponse
    from src.services.mlflow.mlflow_setup import MlflowSetupResult
    from src.utils.user_context import GroupContext

LABEL = "[SUBPROCESS]"


class RunnableCrew(Protocol):
    """What this module needs from a prepared crew, on either engine."""

    step_callback: object
    task_callback: object
    kickoff_async: Callable[..., Awaitable[object]]


@dataclass(frozen=True)
class CrewChildRun:
    """One crew execution, as the child process sees it."""

    execution_id: str
    crew_config: dict[str, object]
    inputs: Optional[dict[str, object]]
    group_context: Optional[GroupContext]
    log_queue: object
    log: logging.Logger

    @property
    def group_id(self) -> Optional[str]:
        """The group the run's services and MLflow are scoped to."""
        return _text(getattr(self.group_context, "primary_group_id", None))


def _text(value: object) -> Optional[str]:
    return value if isinstance(value, str) and value else None


def _count(value: object) -> int:
    return len(value) if isinstance(value, (list, tuple)) else 0


def register_databricks_context_windows(log: logging.Logger) -> None:
    """Teach the engine the context window of each Databricks model.

    The engine's table does not know them and falls back to 8,192 tokens, so
    ``respect_context_window`` never summarises when it should, and models
    like Qwen then answer empty when the context is too large.
    """
    from src.core.llm.transport import LLM_CONTEXT_WINDOW_SIZES
    from src.seeds.model_configs import MODEL_CONFIGS

    for model_name, config in MODEL_CONFIGS.items():
        if config.get("provider") == "databricks":
            window = config.get("context_window", 128000)
            LLM_CONTEXT_WINDOW_SIZES[f"databricks/{model_name}"] = window
    log.info("%s Registered Databricks models' context window sizes", LABEL)


def adopt_crew_group_context(
    crew_config: dict[str, object],
    group_context: Optional[GroupContext],
    log: logging.Logger,
) -> None:
    """Carry the run's tenant into this interpreter's UserContext.

    The subprocess has no request context, and ContextVars do not cross
    processes, so the group (and the OBO token, when there is one) is set
    again here from the payload. The run's event loop task copies this
    context when it is created, so everything on the loop sees it.

    Raises:
        RunTenantError: the payload names no teamspace, or the context did
            not take effect. The entry point makes that the FAILED result.
    """
    from src.services.execution.run_tenant import (
        RunTenantError,
        apply_run_group_context,
    )
    from src.services.llm.manager import set_subprocess_user_token
    from src.utils.user_context import GroupContext, UserContext

    group_id = _text(crew_config.get("group_id"))
    if not group_id:
        # Defence in depth: the parent refuses a run with no teamspace, so a
        # payload without one did not come from it. Stop rather than run.
        raise RunTenantError(
            "The run's payload names no teamspace, so the run was stopped "
            "rather than run without one."
        )
    log.info("%s Setting up UserContext with group_id=%s", LABEL, group_id)
    user_token = _text(crew_config.get("user_token"))
    # Fail-closed: a context that does not take effect stops the run.
    apply_run_group_context(
        GroupContext(
            current_user=getattr(group_context, "current_user", None),
            group_ids=[group_id],
            group_email=_text(crew_config.get("group_email"))
            or f"{group_id}@subprocess",
            access_token=user_token,
        )
    )
    if user_token:
        UserContext.set_user_token(user_token)
        # LiteLLM callbacks run on threads that ContextVars do not reach.
        set_subprocess_user_token(user_token)
        log.info("%s UserContext set with group_id=%s and OBO token", LABEL, group_id)
    else:
        log.info("%s UserContext set with group_id=%s (no OBO token)", LABEL, group_id)
    log.info("%s UserContext verified: %s", LABEL, group_id)


async def prepare_and_run(run: CrewChildRun) -> object:
    """Everything the crew run does on its loop; returns the crew's output."""
    from src.db.database_router import get_smart_db_session
    from src.services.execution.subprocess_bootstrap import open_child_database
    from src.services.mlflow.mlflow_setup import configure_mlflow_in_subprocess
    from src.services.tools.mcp_integration import MCPIntegration

    if await open_child_database():
        run.log.info("%s Lakebase activated on async_session_factory", LABEL)
    else:
        run.log.debug("%s Lakebase not enabled, using local DB", LABEL)
    MCPIntegration.reset_warnings()
    warnings.filterwarnings("ignore")

    db_config = await _load_workspace_config(run)
    # Before any LLM call, so MLflow autolog sees the run's calls.
    mlflow_result = await configure_mlflow_in_subprocess(
        db_config=db_config,
        job_id=run.execution_id,
        execution_id=run.execution_id,
        group_id=run.group_id,
        group_context=run.group_context,
        async_logger=run.log,
    )
    # A context manager, so the router's commit and close run when the crew
    # is done (and its rollback when it fails) before completion is announced.
    async with asynccontextmanager(get_smart_db_session)() as session:
        crew, provider = await _prepare_crew(run, session, mlflow_result)
        await _install_crew_hooks(run, crew, provider)
        memory = _wire_memory(run, crew)
        try:
            result = await _kickoff(run, crew, mlflow_result)
        finally:
            # The last task's memory save is fire-and-forget; it lands, and
            # gets its trace span, only if the run waits for it here.
            await drain_run_memory(run.log, LABEL, memory)
    run.log.info("Crew execution completed successfully")
    await _finish(run, result, mlflow_result)
    return result


async def _load_workspace_config(
    run: CrewChildRun,
) -> Optional[DatabricksConfigResponse]:
    """The workspace's Databricks configuration, which decides MLflow.

    An unreadable configuration (the service reports that as ``KasalError``)
    leaves MLflow off and the run goes on.
    """
    from src.core.exceptions import KasalError
    from src.db.database_router import get_smart_db_session
    from src.services.databricks.workspace.service import DatabricksService

    db_config = None
    try:
        async for session in get_smart_db_session():
            service = DatabricksService(session, group_id=run.group_id)
            db_config = await service.get_databricks_config()
    except KasalError as error:
        run.log.warning("%s Could not load the Databricks config: %s", LABEL, error)
        return None
    run.log.debug(
        "%s db_config loaded: mlflow_enabled=%s",
        LABEL,
        db_config.mlflow_enabled if db_config else "NO_CONFIG",
    )
    await _export_workspace_host(run)
    return db_config


async def _export_workspace_host(run: CrewChildRun) -> None:
    """Put the run's workspace in DATABRICKS_HOST for tools that read it there."""
    from src.utils.databricks_app import export_workspace_host
    from src.utils.databricks_auth import get_auth_context

    auth = await get_auth_context()
    if not (auth and auth.workspace_url):
        run.log.warning("%s No workspace URL available from unified auth", LABEL)
        return
    if export_workspace_host(auth.workspace_url):
        run.log.info(
            "%s Set DATABRICKS_HOST from unified %s auth: %s",
            LABEL,
            auth.auth_method,
            auth.workspace_url,
        )


def _stage_tool_config(run: CrewChildRun) -> Optional[str]:
    """Put what tool building needs into the config; return the OBO token.

    Tools load per group, and a tool config's placeholders (``{tenant_id}``)
    resolve from ``config["inputs"]["inputs"]``, so both go in before the
    ToolFactory is built.
    """
    config = run.crew_config
    if run.group_id:
        config.setdefault("group_id", run.group_id)
        run.log.info("%s Using group_id for services: %s", LABEL, run.group_id)
    if run.inputs:
        nested = config.setdefault("inputs", {})
        if isinstance(nested, dict):
            nested["inputs"] = run.inputs
            run.log.info(
                "%s Injected execution inputs for tool placeholders: %s",
                LABEL,
                list(run.inputs),
            )
        else:
            run.log.warning(
                "%s crew_config['inputs'] is not a dict, cannot inject execution "
                "inputs",
                LABEL,
            )
    user_token = _text(config.get("user_token")) or _text(config.get("access_token"))
    if user_token:
        run.log.info(
            "%s Found user_token in crew_config for OBO authentication (length=%d)",
            LABEL,
            len(user_token),
        )
    else:
        run.log.warning(
            "%s No user_token found in crew_config - tools requiring OBO will "
            "fall back to SPN/PAT auth",
            LABEL,
        )
    return user_token


def _missing_section(config: dict[str, object]) -> str:
    """The most common, actionable reason a crew could not be prepared."""
    if not config.get("tasks"):
        return " — crew has no tasks"
    if not config.get("agents"):
        return " — crew has no agents"
    return ""


async def _prepare_crew(
    run: CrewChildRun,
    session: AsyncSession,
    mlflow_result: Optional[MlflowSetupResult],
) -> tuple[RunnableCrew, TracerProvider]:
    """Build the tools and the crew, with tracing on before the build starts.

    Tracing goes first so a slow MCP tool build is still traced, and the plan
    is logged first so a crew that fails to build still shows what it was
    asked to build.
    """
    from src.services.agent_builder.crew_preparation import CrewPreparation
    from src.services.agent_builder.run_config_log import log_crew_plan
    from src.services.otel_tracing.run_pipeline import install_run_tracer_provider
    from src.services.settings.api_keys import ApiKeysService
    from src.services.tools.tool_factory import ToolFactory
    from src.services.tools.tool_service import ToolService

    tool_service = ToolService(session)
    api_keys_service = ApiKeysService(session, group_id=run.group_id)
    user_token = _stage_tool_config(run)
    tool_factory = await ToolFactory.create(
        run.crew_config, api_keys_service, user_token
    )
    provider = install_run_tracer_provider(
        run.execution_id,
        run.group_context,
        run.log,
        LABEL,
        mlflow_result=mlflow_result,
    )
    log_crew_plan(run.log, run.execution_id, run.crew_config)

    # The crew's own token, for Databricks memory upserts under OBO.
    crew_token = _text(run.crew_config.get("user_token"))
    run.log.info(
        "%s Creating CrewPreparation with user_token: %s", LABEL, bool(crew_token)
    )
    preparation = CrewPreparation(
        run.crew_config, tool_service, tool_factory, crew_token
    )
    # prepare() logs the precise reason and returns a bool; the error names the
    # likeliest cause, so the UI does not show an opaque "Failed to prepare".
    if not await preparation.prepare() or preparation.crew is None:
        raise RuntimeError(
            f"Failed to prepare crew for {run.execution_id}"
            f"{_missing_section(run.crew_config)}"
        )
    crew: RunnableCrew = preparation.crew
    return crew, provider


async def _install_crew_hooks(
    run: CrewChildRun, crew: RunnableCrew, provider: TracerProvider
) -> None:
    """The logs writer, tracing, checkpoints, the crew's callbacks, the gates."""
    from src.core.events import event_bus
    from src.services.agent_builder.checkpoint_adapter import (
        CrewTaskCheckpointRecorder,
    )
    from src.services.execution.kernel.execution_callback import (
        create_execution_callbacks,
    )
    from src.services.execution.kernel.run_observers import register_run_observers
    from src.services.execution.kernel.tool_gates import install_tool_gates

    run.log.info(
        "Process %s initializing event listeners for %s", os.getpid(), run.execution_id
    )
    await start_log_writer(run.execution_id, run.log, LABEL)
    register_run_observers(
        run.execution_id,
        run.group_context,
        run.crew_config,
        bus=event_bus,
        provider=provider,
        log_queue=run.log_queue,
        logger=run.log,
        label=LABEL,
    )
    # Crash-resume checkpointing: every completed task's output is kept, so a
    # killed run resumes without redoing finished tasks.
    CrewTaskCheckpointRecorder(run.execution_id, crew).register(event_bus)
    run.log.info(
        "%s Crew task checkpoint recorder registered for %s", LABEL, run.execution_id
    )
    # The crew's own step and task hooks: execution logs and secret redaction.
    step_callback, task_callback = create_execution_callbacks(
        job_id=run.execution_id,
        config=run.crew_config,
        group_context=run.group_context,
        crew=crew,
    )
    crew.step_callback = step_callback
    crew.task_callback = task_callback
    run.log.info("Set execution callbacks on crew for %s", run.execution_id)
    # Not best-effort: a run whose approval gate cannot be installed fails
    # rather than call approval-flagged tools without asking anyone.
    install_tool_gates(run.execution_id, run.group_context, run.log, LABEL)


def _wire_memory(run: CrewChildRun, crew: RunnableCrew) -> object:
    """Attach recall and persistence through the engine; return the memory.

    Recall is a context provider run at each task's context assembly; persist
    is an output sink fired for every completed task. The run's own request
    leads the recall query: without it a SAVED crew queries with its fixed
    task template on every run and recalls its own history whatever the
    subject. The memory is read through the binding, because under CrewAI the
    crew's ``memory`` field is switched off and Kasal's memory sits elsewhere.
    """
    from src.services.execution.harnesses import active_harness
    from src.services.memory.run.persist import make_memory_output_sink
    from src.services.memory.run.recall import (
        make_memory_context_provider,
        request_from_inputs,
    )

    engine = active_harness()
    memory = engine.crew_memory(crew)
    provider = make_memory_context_provider(memory, request_from_inputs(run.inputs))
    sink = make_memory_output_sink(memory, execution_id=run.execution_id)
    engine.wire_memory(crew, provider=provider, sink=sink)
    if provider is not None or sink is not None:
        run.log.info("Memory recall provider + persist sink attached to crew")
    return memory


def _log_kickoff(run: CrewChildRun, resume_checkpoint: object) -> None:
    config = run.crew_config
    run.log.info(
        "Starting crew execution for %s (PID %s)", run.execution_id, os.getpid()
    )
    run.log.info(
        "Crew: %s v%s, agents: %d, tasks: %d",
        config.get("run_name", "Unnamed"),
        config.get("version", "1.0"),
        _count(config.get("agents")),
        _count(config.get("tasks")),
    )
    run.log.info("Inputs: %s", list(run.inputs) if run.inputs else "none")
    if isinstance(resume_checkpoint, dict):
        run.log.info(
            "%s Resume checkpoint provided for %s (%d completed task(s))",
            LABEL,
            run.execution_id,
            _count(resume_checkpoint.get("completed")),
        )


async def _kickoff(
    run: CrewChildRun, crew: RunnableCrew, mlflow_result: Optional[MlflowSetupResult]
) -> object:
    """Run the crew on the active engine, inside MLflow's root trace if ready.

    The async kickoff, because this already runs on the subprocess's loop and
    the engine refuses a synchronous kickoff there. A resume hands the engine
    the completed tasks of the earlier attempt; it validates them against the
    task list and restores the completed prefix, or runs from scratch.
    """
    from src.services.execution.harnesses import active_harness
    from src.services.mlflow.mlflow_setup import execute_with_mlflow_trace_async

    resume_checkpoint = run.crew_config.get("resume_checkpoint")
    _log_kickoff(run, resume_checkpoint)
    kickoff_kwargs: dict[str, object] = {"from_checkpoint": resume_checkpoint}
    if run.inputs:
        kickoff_kwargs["inputs"] = run.inputs
    kickoff_fn = partial(crew.kickoff_async, **kickoff_kwargs)
    # The engine's event bridge, for the life of the run. Under CrewAI it is
    # what puts that runtime's lifecycle events on the Kasal bus: without it a
    # CrewAI crew writes no checkpoints and its timeline has no task rows.
    with active_harness().event_bridge():
        return await execute_with_mlflow_trace_async(
            kickoff_coro_fn=kickoff_fn,
            mlflow_result=mlflow_result,
            flow_config=run.crew_config,
            inputs=run.inputs,
            async_logger=run.log,
            trace_label="crew_kickoff",
            execution_id=run.execution_id,
        )


async def _finish(
    run: CrewChildRun, result: object, mlflow_result: Optional[MlflowSetupResult]
) -> None:
    """Announce the outcome, then flush MLflow, OTel and the MCP adapters.

    The announcement comes first. The parent still writes the final status
    once this process exits, with the A2UI-composed result only it can build;
    that second write upgrades the plain answer stored here.
    """
    from src.services.mlflow.mlflow_setup import post_execution_mlflow_cleanup
    from src.services.otel_tracing import shutdown_provider
    from src.services.tools.mcp_handler import stop_all_adapters

    raw = getattr(result, "raw", None)
    await announce_early(
        run.execution_id,
        {
            "status": "COMPLETED",
            "message": "Crew execution completed",
            "result": raw if raw is not None or result is None else str(result),
        },
        run.log,
        LABEL,
    )
    await post_execution_mlflow_cleanup(
        mlflow_result=mlflow_result,
        execution_id=run.execution_id,
        group_id=run.group_id,
        async_logger=run.log,
    )
    # The OTel provider flushes its remaining spans; the MCP adapters close
    # their streaming HTTP connections.
    shutdown_provider()
    await stop_all_adapters()


def crew_output(result: object) -> object:
    """The crew's answer: its raw text where it has one, else its text form."""
    if hasattr(result, "raw"):
        return result.raw
    return str(result)


def close_run_loop(loop: asyncio.AbstractEventLoop) -> None:
    """Finish the run's work on its loop, dispose the engines, close the loop.

    The event pipe goes first, so the parent's relay ends cleanly instead of
    being cancelled mid-stream. ``finish_database_work`` drains pending work
    before disposing the engines, and is bounded and best-effort.
    """
    from src.db.session import dispose_engines
    from src.services.execution.event_pipe import close_active_pipe_writer
    from src.services.execution.subprocess_bootstrap import finish_database_work

    try:
        close_active_pipe_writer()
        finish_database_work(loop, dispose_engines)
    finally:
        loop.close()
