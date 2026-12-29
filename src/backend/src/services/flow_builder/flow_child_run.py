"""The flow subprocess's run: set up, run the flow, finish, close the loop.

``process_executor.run_flow_in_process`` is what the parent spawns. It reads
the payload and owns the process (signals, stdout, the FAILED result); this
module is the part that runs on the child's event loop:

1. ``run_flow_body``: open the database, install the run's hooks (logs writer,
   crash-resume checkpoints, tracing, the event pipe, tool gates), configure
   MLflow, run the flow, then announce the outcome and drain memory.
2. ``close_run_loop``: stop what the run left on the loop, then close it.

Subsystem imports stay inside the functions, as they were in the entry point:
the child imports them when it reaches the step, and the unit tests stub some
of them (``src.core.events`` among them) in ``sys.modules`` while they run.
``FlowCrewCheckpointRecorder`` is the exception and is imported here at module
level on purpose: it pulls in ``src.core.events.types``, and importing that
inside a stub window caches a mock-holding module that breaks unrelated
suites on the same worker (see services/execution/CLAUDE.md).
"""

from __future__ import annotations

import asyncio
import logging
import sys
import warnings
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

from src.services.execution.child_run import (
    announce_early,
    drain_run_memory,
    start_log_writer,
)
from src.services.flow_builder.checkpoint_adapter import FlowCrewCheckpointRecorder
from src.services.flow_builder.run_outcome import early_announcement

if TYPE_CHECKING:
    from opentelemetry.sdk.trace import TracerProvider

    from src.services.mlflow.mlflow_setup import MlflowSetupResult
    from src.utils.user_context import GroupContext

LABEL = "[FLOW_SUBPROCESS]"


@dataclass(frozen=True)
class FlowChildRun:
    """One flow execution, as the child process sees it."""

    execution_id: str
    flow_config: dict[str, object]
    group_context: Optional[GroupContext]
    group_id: Optional[str]
    log_queue: object
    log: logging.Logger


def _text(value: object) -> Optional[str]:
    return value if isinstance(value, str) and value else None


def _record(value: object) -> dict[str, object]:
    return value if isinstance(value, dict) else {}


def adopt_group_context(
    group_context: Optional[GroupContext],
    flow_config: dict[str, object],
    log: logging.Logger,
) -> str:
    """Carry the run's tenant into this interpreter; return its group id.

    ContextVars do not cross processes, so the group context (and the OBO
    token, when the run has one) is set again here. No context, one that
    names no teamspace, or one that does not take effect stops the run
    (``RunTenantError``): authentication reads it, so carrying on would use
    whatever was there.
    """
    from src.services.execution.run_tenant import (
        RunTenantError,
        apply_run_group_context,
    )
    from src.utils.user_context import UserContext

    if group_context is None:
        # Defence in depth: the parent refuses a run with no teamspace.
        raise RunTenantError(
            "The run was handed no teamspace context, so it was stopped "
            "rather than run without one."
        )
    group_id = apply_run_group_context(group_context)
    log.info("%s UserContext set and verified with group_id: %s", LABEL, group_id)
    user_token = _text(flow_config.get("user_token"))
    if user_token:
        UserContext.set_user_token(user_token)
        log.info("%s UserContext set with OBO token", LABEL)
    return group_id


async def run_flow_body(run: FlowChildRun) -> object:
    """Everything the flow run does on its loop, setup first.

    A failure while the flow runs is logged, MLflow is still flushed so the
    partial trace lands, and the error goes on to the entry point, which turns
    it into the run's FAILED result.
    """
    from src.services.execution.subprocess_bootstrap import open_child_database
    from src.services.mlflow.mlflow_setup import post_execution_mlflow_cleanup
    from src.services.otel_tracing.run_pipeline import attach_mlflow_exporter
    from src.services.tools.mcp_integration import MCPIntegration

    if await open_child_database():
        run.log.info("%s Lakebase activated on async_session_factory", LABEL)
    else:
        run.log.debug("%s Lakebase not enabled, using local DB", LABEL)

    recorder, provider = await _install_run_hooks(run)
    mlflow_result = await _configure_mlflow(run)
    attach_mlflow_exporter(
        provider, run.execution_id, run.group_context, mlflow_result, run.log, LABEL
    )
    MCPIntegration.reset_warnings()

    try:
        return await _run_and_finish(run, mlflow_result, recorder)
    except Exception:
        run.log.error("%s Flow execution error", LABEL, exc_info=True)
        await post_execution_mlflow_cleanup(
            mlflow_result=mlflow_result,
            execution_id=run.execution_id,
            group_id=run.group_id,
            async_logger=run.log,
        )
        raise


async def _install_run_hooks(
    run: FlowChildRun,
) -> tuple[FlowCrewCheckpointRecorder, TracerProvider]:
    """The logs writer, checkpoints, tracing, the event pipe and the tool gates.

    The writer starts first, on the loop that will stop it. Checkpointing is
    registered before and apart from tracing: it is crash recovery, not
    telemetry, so tracing being unavailable must not switch it off. It is
    written by its own recorder, never derived from traces, which can be
    sampled or pruned for reasons that have nothing to do with resume.
    """
    from src.core.events import event_bus
    from src.services.execution.kernel.run_observers import register_run_observers
    from src.services.execution.kernel.tool_gates import install_tool_gates
    from src.services.otel_tracing.run_pipeline import install_run_tracer_provider

    await start_log_writer(run.execution_id, run.log, LABEL)

    config = run.flow_config
    recorder = FlowCrewCheckpointRecorder(
        run.execution_id,
        flow_uuid=_text(config.get("flow_uuid"))
        or _text(config.get("resume_from_flow_uuid")),
    ).register(event_bus)
    run.log.info(
        "%s Flow checkpoint recorder registered for %s", LABEL, run.execution_id
    )

    provider = install_run_tracer_provider(
        run.execution_id,
        run.group_context,
        run.log,
        LABEL,
        service_name="kasal-flow-engine",
    )
    register_run_observers(
        run.execution_id,
        run.group_context,
        config,
        bus=event_bus,
        provider=provider,
        log_queue=run.log_queue,
        logger=run.log,
        label=LABEL,
    )
    run.log.info("%s Tracing and event listeners initialized", LABEL)

    # A run whose approval gate cannot be installed fails here rather than
    # call approval-flagged tools without asking anyone.
    install_tool_gates(run.execution_id, run.group_context, run.log, LABEL)
    return recorder, provider


async def _configure_mlflow(run: FlowChildRun) -> Optional[MlflowSetupResult]:
    """MLflow tracing for this run, when the workspace has it switched on.

    MLflow is optional for a run: a workspace configuration that cannot be read
    (the service reports that as ``KasalError``) leaves it off and the run
    goes on. ``configure_mlflow_in_subprocess`` reports its own failures on
    the result rather than raising.
    """
    from src.core.exceptions import KasalError
    from src.db.database_router import get_smart_db_session
    from src.services.databricks.workspace.service import DatabricksService
    from src.services.mlflow.mlflow_setup import configure_mlflow_in_subprocess

    db_config = None
    try:
        async for session in get_smart_db_session():
            service = DatabricksService(session, group_id=run.group_id)
            db_config = await service.get_databricks_config()
    except KasalError as error:
        run.log.warning(
            "%s MLflow not configured: workspace configuration unreadable: %s",
            LABEL,
            error,
        )
        return None
    if not db_config:
        return None

    result = await configure_mlflow_in_subprocess(
        db_config=db_config,
        job_id=run.execution_id,
        execution_id=run.execution_id,
        group_id=run.group_id,
        group_context=run.group_context,
        async_logger=run.log,
    )
    if result.tracing_ready:
        run.log.info(
            "%s MLflow tracing ready (experiment=%s)", LABEL, result.experiment_name
        )
    elif result.error:
        run.log.warning("%s MLflow setup warning: %s", LABEL, result.error)
    return result


def _flow_id(flow_config: dict[str, object]) -> Optional[str]:
    return _text(flow_config.get("flow_id")) or _text(
        _record(flow_config.get("inputs")).get("flow_id")
    )


def _log_flow_start(run: FlowChildRun, flow_id: Optional[str]) -> None:
    config = run.flow_config
    run.log.info(
        "%s Starting flow execution: flow_id=%s execution_id=%s run_name=%s",
        LABEL,
        flow_id,
        run.execution_id,
        config.get("run_name"),
    )
    run.log.info("%s flow_config keys: %s", LABEL, sorted(config))
    if "inputs" in config:
        run.log.info(
            "%s flow_config['inputs'] keys: %s",
            LABEL,
            sorted(_record(config.get("inputs"))),
        )


async def _run_and_finish(
    run: FlowChildRun,
    mlflow_result: Optional[MlflowSetupResult],
    recorder: FlowCrewCheckpointRecorder,
) -> object:
    """Run the flow on the active engine, then finish what it started."""
    from src.db.database_router import get_smart_db_session
    from src.services.execution.harnesses import active_harness
    from src.services.flow_builder.flow_runner_service import FlowRunnerService
    from src.services.mlflow.mlflow_setup import execute_with_mlflow_trace_async

    config = run.flow_config
    flow_id = _flow_id(config)
    inputs = config.get("inputs")
    _log_flow_start(run, flow_id)
    # A context manager, so the router's commit and close run when the flow
    # is done (and its rollback when it fails) before its outcome is announced.
    async with asynccontextmanager(get_smart_db_session)() as session:
        flow_runner = FlowRunnerService(session)
        # A flow's crews run on the selected engine; under CrewAI this bridge
        # is what carries their lifecycle events to the Kasal bus, and so to
        # the checkpoint recorder and the trace.
        with active_harness().event_bridge():
            result = await execute_with_mlflow_trace_async(
                kickoff_coro_fn=flow_runner.run_flow,
                mlflow_result=mlflow_result,
                flow_config=config,
                inputs=inputs if isinstance(inputs, dict) else None,
                async_logger=run.log,
                execution_id=run.execution_id,
                flow_id=flow_id,
                job_id=run.execution_id,
                run_name=config.get("run_name"),
                config=config,
            )
    run.log.info("%s Flow body returned; reading its outcome", LABEL)
    await _finish_flow(run, result, mlflow_result, recorder)
    return result


async def _finish_flow(
    run: FlowChildRun,
    result: object,
    mlflow_result: Optional[MlflowSetupResult],
    recorder: FlowCrewCheckpointRecorder,
) -> None:
    """Close the checkpoint, announce the outcome, then drain and clean up."""
    from src.services.mlflow.mlflow_setup import post_execution_mlflow_cleanup

    # Kept, not dropped: a flow checkpoint is a re-run point, so a finished
    # flow stays resumable from the middle. Finished here because a flow
    # has no single completion event (one fires per crew inside it).
    recorder.finish()

    # COMPLETED with its answer, FAILED with its error (run_flow RETURNS a
    # failure rather than raising), or nothing for a HITL pause.
    announcement = early_announcement(result)
    if announcement is None:
        run.log.info(
            "%s %s paused for approval, not announcing completion",
            LABEL,
            run.execution_id,
        )
    else:
        await announce_early(run.execution_id, announcement, run.log, LABEL)

    await drain_run_memory(run.log, LABEL)
    await post_execution_mlflow_cleanup(
        mlflow_result=mlflow_result,
        execution_id=run.execution_id,
        group_id=run.group_id,
        async_logger=run.log,
    )


def close_run_loop(loop: asyncio.AbstractEventLoop, log: logging.Logger) -> None:
    """Stop what the run left on its loop, then close the loop.

    The loop is closed even if a step before it raises; the error then goes to
    the entry point. None of these steps raises in practice: each helper
    handles its own failures.
    """
    from src.db.loop_operations import _dispose_thread_local_lakebase
    from src.services.memory.storage.bridge_loop import shutdown_bridge_loop

    try:
        _stop_run_services(loop, log)
    finally:
        _silence_unawaited_coroutine_warnings()
        # The memory bridge loop runs its own Lakebase engine on a daemon
        # thread, which interpreter exit kills mid-connection; stop it first.
        shutdown_bridge_loop(timeout=5.0)
        # Return this thread's Lakebase connection to its pool while its loop
        # is alive, or its later close raises "Event loop is closed".
        _dispose_thread_local_lakebase(loop)
        loop.close()


def _stop_run_services(loop: asyncio.AbstractEventLoop, log: logging.Logger) -> None:
    from src.services.execution.event_pipe import close_active_pipe_writer
    from src.services.execution.logs.writer_task import LogWriterTask
    from src.services.otel_tracing import shutdown_provider

    # The last token chunks and the EOF sentinel, so the parent's relay ends
    # cleanly instead of waiting out its grace period.
    close_active_pipe_writer()
    shutdown_provider()
    # The logs writer keeps the loop busy until it is told to stop.
    log.info("%s Stopping the log writer", LABEL)
    loop.run_until_complete(LogWriterTask.stop_writer())
    _close_litellm_clients(loop)
    pending = asyncio.all_tasks(loop)
    for task in pending:
        task.cancel()
    if pending:
        loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))


def _close_litellm_clients(loop: asyncio.AbstractEventLoop) -> None:
    """Close litellm's cached async HTTP clients while their loop is alive.

    Only when litellm was loaded: the transport does not use it, and importing
    it just to close nothing would slow every flow's exit.
    """
    if "litellm" not in sys.modules:
        return
    from litellm.llms.custom_httpx.async_client_cleanup import (
        close_litellm_async_clients,
    )

    loop.run_until_complete(close_litellm_async_clients())


def _silence_unawaited_coroutine_warnings() -> None:
    # litellm's loop hooks warn about coroutines they never awaited once the
    # loop is gone; harmless at this point, and noise in every flow's log.
    warnings.filterwarnings(
        "ignore", category=RuntimeWarning, message=".*coroutine.*was never awaited"
    )
    warnings.filterwarnings(
        "ignore", category=RuntimeWarning, message=".*Enable tracemalloc.*"
    )
    warnings.filterwarnings(
        "ignore", category=RuntimeWarning, module=".*async_client_cleanup.*"
    )
