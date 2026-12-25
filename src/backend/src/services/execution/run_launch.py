"""Decisions behind ``ExecutionService.create_execution``: what a new run is.

``create_execution`` used to be one 480-line method. Its steps fall in two groups.
This module holds the group that DECIDES what the run is: its naming inputs, its
placeholder name, whether a crew or flow is launchable, which flow it runs, the
inputs it stores, the harness it runs on and the links to a saved crew or a run it
resumes. The facade in ``service.py`` keeps the order of those steps, the
in-memory registry, the status write and the background launch, so the patch
points on ``ExecutionStatusService`` and the task shape stay where they were.

Nothing here commits, opens a session of its own or starts a process. Sessions
are passed in by the caller, which owns the request.
"""

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Optional, Tuple, Union

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError
from src.core.logger import LoggerManager
from src.schemas.execution import CrewConfig, ExecutionStatus
from src.services.decisions.model_selection import ModelSelection
from src.services.execution.config import run_freeze
from src.services.execution.flow_name_inputs import extract_flow_name_inputs
from src.services.execution.naming import run_name_model
from src.services.execution.serialization import sanitize_for_database
from src.services.execution.stored_inputs import mask_run_inputs
from src.utils.user_context import GroupContext, UserContext


@dataclass
class NewRun:
    """The identity and stored shape of the ``executionhistory`` row a launch writes."""

    execution_id: str
    execution_type: str
    run_name: str
    sanitized_inputs: Dict[str, object]
    flow_id: Optional[object]
    created_at: datetime


def launch_logger(execution_type: str) -> logging.Logger:
    """The logger a launch writes to: flow runs log to the flow logger."""
    if execution_type.lower() == "flow":
        return LoggerManager.get_instance().flow
    return LoggerManager.get_instance().crew


@dataclass
class RunPlan:
    """What a run is named, checked and linked to, decided before its row is written."""

    run_name: str
    agents_yaml: Dict[str, Dict[str, object]]
    tasks_yaml: Dict[str, Dict[str, object]]
    model: Optional[str]
    auto: Optional[ModelSelection]
    flow_id: Optional[object]


async def prepare_run(
    config: CrewConfig,
    *,
    execution_type: str,
    execution_id: str,
    session: AsyncSession,
    group_context: Optional[GroupContext],
) -> RunPlan:
    """Freeze, name and check a run before anything is written for it.

    The order matters and is the order it always was: freeze the config, name it,
    install the caller's group, put the placeholder name on the config, refuse an
    unlaunchable crew, then authorize the flow. ``session`` is the caller's session;
    it is only read here, never committed.
    """
    log = launch_logger(execution_type)
    # Freeze the config first ("auto" becomes one enabled model, saved agent settings
    # are snapshot): history and worker see only this.
    auto = await run_freeze.freeze(config, session, group_context)
    model = await run_name_model(
        config, session, getattr(group_context, "primary_group_id", None)
    )
    agents_yaml, tasks_yaml = naming_inputs(config, execution_type, log)
    # GroupContext must be visible to authentication: both OBO (user token) and PAT
    # (group id) lookups read it from UserContext.
    install_group_context(group_context, log)

    # Start with an instant deterministic placeholder name. The LLM rename is a full
    # model roundtrip and happens off the critical path, after the row exists.
    run_name = derive_placeholder_run_name(agents_yaml, tasks_yaml)
    log.debug(
        "[ExecutionService.create_execution] Placeholder run_name: %s for "
        "execution_id: %s",
        run_name,
        execution_id,
    )
    # Add run_name to config inputs for crew consistency
    config.inputs = config.inputs or {}
    config.inputs["run_name"] = run_name

    refuse_empty_crew(execution_type, agents_yaml, tasks_yaml)
    flow_id = await resolve_flow_id(
        config, execution_type, execution_id, session, group_context
    )
    return RunPlan(
        run_name=run_name,
        agents_yaml=agents_yaml,
        tasks_yaml=tasks_yaml,
        model=model,
        auto=auto,
        flow_id=flow_id,
    )


def install_group_context(
    group_context: Optional[GroupContext], log: logging.Logger
) -> None:
    """Make the caller's group (and OBO token) visible to this run's auth lookups."""
    if not group_context:
        return
    UserContext.set_group_context(group_context)
    log.info(
        "[ExecutionService.create_execution] Set GroupContext for execution name "
        "generation: primary_group_id=%s, has_access_token=%s",
        group_context.primary_group_id,
        bool(group_context.access_token),
    )
    # OBO authentication reads the user token, so it is set alongside the group.
    if group_context.access_token:
        UserContext.set_user_token(group_context.access_token)
        log.info(
            "[ExecutionService.create_execution] Set user_token for OBO authentication"
        )


def naming_inputs(
    config: CrewConfig, execution_type: str, log: logging.Logger
) -> Tuple[Dict[str, Dict[str, object]], Dict[str, Dict[str, object]]]:
    """The agents and tasks a run is named from.

    A flow keeps its agents and tasks in its nodes, not in ``agents_yaml`` and
    ``tasks_yaml``, so when those are empty they are read from the flow instead.
    """
    agents_yaml: Dict[str, Dict[str, object]] = (
        config.agents_yaml if isinstance(config.agents_yaml, dict) else {}
    )
    tasks_yaml: Dict[str, Dict[str, object]] = (
        config.tasks_yaml if isinstance(config.tasks_yaml, dict) else {}
    )
    if execution_type == "flow" and not agents_yaml and not tasks_yaml:
        log.info(
            "[ExecutionService.create_execution] Flow execution detected with empty "
            "agents_yaml/tasks_yaml - extracting from nodes"
        )
        agents_yaml, tasks_yaml = extract_flow_name_inputs(config)
        log.info(
            "[ExecutionService.create_execution] Extracted %d agents and %d tasks "
            "from flow config for name generation",
            len(agents_yaml),
            len(tasks_yaml),
        )
    return agents_yaml, tasks_yaml


def derive_placeholder_run_name(
    agents_yaml: Dict[str, Dict[str, object]], tasks_yaml: Dict[str, Dict[str, object]]
) -> str:
    """Instant, deterministic run name used until the LLM rename lands.

    Prefers the first task's name/description, then the first agent role,
    then a timestamped fallback — no model call, no DB roundtrip.
    """
    for cfg in (tasks_yaml or {}).values():
        if not isinstance(cfg, dict):
            continue
        candidate = str(cfg.get("name") or cfg.get("description") or "").strip()
        if candidate:
            return " ".join(candidate.split()[:4])
    for cfg in (agents_yaml or {}).values():
        if not isinstance(cfg, dict):
            continue
        candidate = str(cfg.get("role") or cfg.get("name") or "").strip()
        if candidate:
            return " ".join(candidate.split()[:4]) + " Run"
    return f"Execution-{datetime.now().strftime('%Y%m%d_%H%M%S')}"


def refuse_empty_crew(
    execution_type: str,
    agents_yaml: Dict[str, Dict[str, object]],
    tasks_yaml: Dict[str, Dict[str, object]],
) -> None:
    """A crew with no agent or no task can only fail: refuse it before a row exists.

    It used to answer 200 and then go FAILED.
    """
    if execution_type == "crew" and not (agents_yaml and tasks_yaml):
        raise BadRequestError(
            "A crew run needs at least one agent and one task "
            "(agents_yaml, tasks_yaml)"
        )


async def resolve_flow_id(
    config: CrewConfig,
    execution_type: str,
    execution_id: str,
    session: AsyncSession,
    group_context: Optional[GroupContext],
) -> Optional[object]:
    """The saved flow a flow run executes, after the caller is allowed to run it.

    A flow run names a saved flow (``flow_id`` on the config or in its inputs) or
    carries nodes for an ad-hoc run ("test before save" on the canvas). A saved
    flow is authorized before anything is persisted or queued.
    """
    if execution_type != "flow":
        return None
    log = launch_logger(execution_type)
    log.info(
        "[ExecutionService.create_execution] Creating flow execution for "
        "execution_id: %s",
        execution_id,
    )
    flow_id = _flow_id_from_config(config, log)
    if not flow_id and not _has_nodes(config, log):
        raise BadRequestError(
            "Either flow_id or nodes must be provided for flow execution"
        )
    if flow_id:
        from src.services.flow_builder.flow_service import FlowService

        # The service takes a UUID or a string; any other value is read as its text.
        target: Union[uuid.UUID, str] = (
            flow_id if isinstance(flow_id, (uuid.UUID, str)) else str(flow_id)
        )
        await FlowService(session).get_flow_for_execution(
            target, group_context, allow_unsaved=bool(config.nodes)
        )
    return flow_id


def _flow_id_from_config(config: CrewConfig, log: logging.Logger) -> Optional[object]:
    """``flow_id`` as set on the config, else as an entry of its inputs."""
    if hasattr(config, "flow_id") and config.flow_id:
        log.info(
            "[ExecutionService.create_execution] Using flow_id from config: %s",
            config.flow_id,
        )
        return config.flow_id
    if config.inputs and "flow_id" in config.inputs:
        flow_id = config.inputs.get("flow_id")
        log.info(
            "[ExecutionService.create_execution] Using flow_id from inputs: %s",
            flow_id,
        )
        return flow_id
    return None


def _has_nodes(config: CrewConfig, log: logging.Logger) -> bool:
    """True for an ad-hoc flow run carrying canvas nodes (edges may be empty)."""
    has_nodes = (
        hasattr(config, "nodes") and config.nodes is not None and len(config.nodes) > 0
    )
    if has_nodes:
        edge_count = len(config.edges) if config.edges else 0
        log.info(
            "[ExecutionService.create_execution] No flow_id provided, but nodes "
            "(%d) and edges (%d) present - allowing ad-hoc flow execution",
            len(config.nodes or []),
            edge_count,
        )
    return bool(has_nodes)


def build_run_inputs(
    config: CrewConfig,
    execution_type: str,
    flow_id: Optional[object],
    execution_id: str,
    log: logging.Logger,
) -> Dict[str, object]:
    """The inputs a run stores in its row, before masking.

    Also stamps ``flow_id`` onto the config's own inputs, which the worker reads.
    """
    inputs: Dict[str, object] = {
        "agents_yaml": config.agents_yaml,
        "tasks_yaml": config.tasks_yaml,
        "inputs": config.inputs,
        "reasoning": config.reasoning if hasattr(config, "reasoning") else False,
        "model": config.model,
        "execution_type": execution_type,
        "schema_detection_enabled": config.schema_detection_enabled,
    }
    if execution_type == "flow":
        _add_flow_definition(inputs, config, flow_id, execution_id, log)
    if flow_id:
        inputs["flow_id"] = flow_id
        if not config.inputs:
            config.inputs = {}
        config.inputs["flow_id"] = str(flow_id)
        log.info(
            "[ExecutionService.create_execution] Added flow_id %s to config.inputs",
            flow_id,
        )
    return inputs


def _add_flow_definition(
    inputs: Dict[str, object],
    config: CrewConfig,
    flow_id: Optional[object],
    execution_id: str,
    log: logging.Logger,
) -> None:
    """Put a flow's nodes, edges and flow_config into the stored inputs."""
    if hasattr(config, "nodes") and config.nodes:
        inputs["nodes"] = config.nodes
        log.info(
            "[ExecutionService.create_execution] Added %d nodes to flow execution",
            len(config.nodes),
        )
    elif not flow_id:
        log.warning(
            "[ExecutionService.create_execution] No nodes provided for flow execution "
            "%s and no flow_id present, this will cause an error",
            execution_id,
        )
    else:
        log.info(
            "[ExecutionService.create_execution] No nodes provided for flow execution "
            "%s, but flow_id %s is present. Nodes will be loaded from the database.",
            execution_id,
            flow_id,
        )
    if hasattr(config, "edges") and config.edges:
        inputs["edges"] = config.edges
        log.info(
            "[ExecutionService.create_execution] Added %d edges to flow execution",
            len(config.edges),
        )
    if hasattr(config, "flow_config") and config.flow_config:
        inputs["flow_config"] = config.flow_config
        log.info(
            "[ExecutionService.create_execution] Added flow_config to flow execution"
        )


def stored_inputs(inputs: Dict[str, object], log: logging.Logger) -> Dict[str, object]:
    """Mask credentials, then make every value JSON-safe, before the row is written.

    Masking runs first: a secret (client_secret, password, token ...) must never be
    persisted in plaintext.
    """
    masked = mask_run_inputs(inputs)
    log.info(
        "[ExecutionService.create_execution] Masked sensitive fields in inputs "
        "before database storage"
    )
    return sanitize_for_database(masked)


async def build_execution_record(
    config: CrewConfig,
    run: NewRun,
    session: Optional[AsyncSession],
    group_context: Optional[GroupContext],
) -> Dict[str, object]:
    """The ``ExecutionStatusService.create_execution`` payload for a new run.

    The row starts RUNNING so the run is visible at once. ``run.created_at`` is passed
    in so the caller stamps the time once, for the row and the in-memory entry.
    """
    log = launch_logger(run.execution_type)
    execution_data: Dict[str, object] = {
        "job_id": run.execution_id,
        "status": ExecutionStatus.RUNNING.value,
        "inputs": run.sanitized_inputs,
        # ExecutionHistory.planning stays as a historical-record column but is
        # no longer populated from the request — Kasal has no planner, so the
        # column default (False) applies to every new row.
        "run_name": run.run_name,
        "created_at": run.created_at,
        "execution_type": (
            run.execution_type.lower() if run.execution_type else "crew"
        ),
    }
    _stamp_harness(execution_data, config, run.execution_id, log)
    if run.execution_type == "flow" and run.flow_id:
        # flow_id is a UUID for the database; a string is parsed here.
        execution_data["flow_id"] = (
            uuid.UUID(run.flow_id) if isinstance(run.flow_id, str) else run.flow_id
        )
        log.info(
            "[ExecutionService.create_execution] Setting flow_id %s in execution_data "
            "for flow execution",
            run.flow_id,
        )
    await _link_saved_crew(
        execution_data, config, run.execution_type, session, group_context
    )
    if getattr(config, "trigger_type", None):
        execution_data["trigger_type"] = config.trigger_type
    await _link_resumed_from(execution_data, config, session)
    return execution_data


def _stamp_harness(
    execution_data: Dict[str, object],
    config: CrewConfig,
    execution_id: str,
    log: logging.Logger,
) -> None:
    """Record the harness the run asked for, if it named one.

    The row is the source of truth: the subprocess inherits it and a resume reuses
    it. A run naming none leaves the key absent, and the configured default applies.
    """
    requested = getattr(config, "harness", None)
    if not requested:
        return
    from src.services.execution.harnesses import coerce

    chosen = coerce(requested)
    if chosen is None:
        log.warning(
            "[ExecutionService.create_execution] Ignoring unknown harness %r for %s; "
            "using the configured default",
            requested,
            execution_id,
        )
        return
    execution_data["harness"] = chosen.value
    log.info(
        "[ExecutionService.create_execution] %s runs on the %s harness (named by the run)",
        execution_id,
        chosen.value,
    )


async def _link_saved_crew(
    execution_data: Dict[str, object],
    config: CrewConfig,
    execution_type: str,
    session: Optional[AsyncSession],
    group_context: Optional[GroupContext],
) -> None:
    """Link a crew run to its saved crew, when that crew is in the run's workspace."""
    crew_id = getattr(config, "crew_id", None)
    if execution_type == "flow" or not crew_id:
        return
    from src.services.catalog.run_lookup import crew_id_to_record

    execution_data["crew_id"] = await crew_id_to_record(session, crew_id, group_context)


async def _link_resumed_from(
    execution_data: Dict[str, object],
    config: CrewConfig,
    session: Optional[AsyncSession],
) -> None:
    """Stamp the resume chain link a flow resume shares with the crew path."""
    resumed_from = getattr(config, "resume_from_execution_id", None)
    if not resumed_from:
        return
    try:
        execution_data["resumed_from_execution_id"] = int(resumed_from)
    except (TypeError, ValueError):
        # The field is typed int, but the flow API has historically accepted a
        # job_id string here; resolve it rather than dropping the link.
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        if session:
            source = await ExecutionHistoryRepository(session).get_execution_by_job_id(
                str(resumed_from)
            )
            if source:
                execution_data["resumed_from_execution_id"] = source.id
