"""Hand a launched run to the engine that executes it: the ``execution_type`` switch.

``ExecutionService.run_crew_execution`` used to hold the flow, crew and light-agent
branches inline, with the flow's config assembled field by field. The facade keeps
the error handling that marks a run FAILED when its launch goes wrong. This module
keeps the choice of engine call and the shape of the config each one receives.

The engine is passed in, so the facade decides which ``KasalExecutionService`` is
used and a test that patches ``service.KasalExecutionService`` still takes effect.
"""

import logging
from typing import Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError
from src.schemas.execution import CrewConfig
from src.services.execution.kasal_service import KasalExecutionService
from src.services.execution.serialization import sanitize_for_database
from src.utils.user_context import GroupContext

#: Config fields a flow run is rebuilt from. The same list serves a config that dumps
#: and one that is read attribute by attribute. It carries the conversation fields
#: (``session_id``, ``user_message``) and the HITL ``approval_decision``.
_FLOW_CONFIG_FIELDS = (
    "nodes",
    "edges",
    "flow_config",
    "model",
    "inputs",
    "resume_from_flow_uuid",
    "resume_from_execution_id",
    "resume_from_crew_sequence",
    "session_id",
    "user_message",
    "approval_decision",
)


async def dispatch_run(
    engine: KasalExecutionService,
    execution_id: str,
    config: CrewConfig,
    execution_type: str,
    group_context: Optional[GroupContext],
    session: Optional[AsyncSession],
    log: logging.Logger,
) -> Dict[str, object]:
    """Send one launched run to the engine its ``execution_type`` names.

    Raises ``BadRequestError`` for a type no engine runs. ``CrewConfig`` rejects
    such a value with a 422; this is for a caller that builds the config in code.
    """
    kind = execution_type.lower()
    if kind == "flow":
        return await _dispatch_flow(engine, execution_id, config, group_context, log)
    if kind == "crew":
        log.debug(
            "[run_crew_execution] This is a CREW execution - delegating to "
            "KasalExecutionService"
        )
        log.debug(
            "[run_crew_execution] Calling crew_execution_service.run_crew_execution "
            "for job_id: %s",
            execution_id,
        )
        # This call should handle PREPARING/RUNNING updates internally
        result = await engine.run_crew_execution(
            execution_id=execution_id,
            config=config,
            group_context=group_context,
            session=session,
        )
        log.info(
            "[run_crew_execution] Successfully initiated crew execution via "
            "KasalExecutionService for job_id: %s. Result: %s",
            execution_id,
            result,
        )
        return result
    if kind == "agent":
        # Light "chat" mode: run a SINGLE agent via Agent.kickoff_async (no crew,
        # no tasks/process). Reuses the same RUNNING row + status/SSE plumbing.
        log.info(
            "[run_crew_execution] This is a LIGHT AGENT execution - delegating to "
            "KasalExecutionService for job_id: %s",
            execution_id,
        )
        result = await engine.run_light_agent_execution(
            execution_id=execution_id,
            config=config,
            group_context=group_context,
            session=session,
        )
        log.info(
            "[run_crew_execution] Light agent execution finished for job_id: %s. "
            "Result: %s",
            execution_id,
            result,
        )
        return result
    # CrewConfig rejects any other value with a 422; this is for a caller that
    # builds the config in code. It used to start a stub that marked the run
    # COMPLETED with a made-up result.
    raise BadRequestError(detail=f"Unsupported execution_type '{execution_type}'")


async def _dispatch_flow(
    engine: KasalExecutionService,
    execution_id: str,
    config: CrewConfig,
    group_context: Optional[GroupContext],
    log: logging.Logger,
) -> Dict[str, object]:
    log.info(
        "[run_crew_execution] This is a FLOW execution - delegating to "
        "KasalExecutionService"
    )
    execution_config = flow_config_from(config, log)
    flow_id = _flow_id_of(config, log)
    # Sanitize the config for database
    sanitized_config = sanitize_for_database(execution_config)
    result = await engine.run_flow_execution(
        flow_id=str(flow_id) if flow_id else None,
        nodes=sanitized_config.get("nodes"),
        edges=sanitized_config.get("edges"),
        job_id=execution_id,
        config=sanitized_config,
        group_context=group_context,
    )
    log.info("[run_crew_execution] Flow execution initiated: %s", result)
    return result


def flow_config_from(config: CrewConfig, log: logging.Logger) -> Dict[str, object]:
    """The dict a flow run is launched with, built from the request's config.

    A pydantic model is dumped whole. If the dump fails, or the config has no
    ``model_dump``, the flow is rebuilt from ``_FLOW_CONFIG_FIELDS`` read off the
    config's attributes.
    """
    execution_config: Dict[str, object] = {}
    if hasattr(config, "model_dump"):
        try:
            execution_config = config.model_dump()
        except Exception as dump_error:
            # A flow that cannot be dumped still launches, from its attributes.
            log.warning(
                "[run_crew_execution] Error calling model_dump() on config: %s",
                dump_error,
                exc_info=True,
            )
            _copy_attributes(execution_config, config)
    else:
        _copy_attributes(execution_config, config)
    return execution_config


def _copy_attributes(target: Dict[str, object], source: CrewConfig) -> None:
    for attr in _FLOW_CONFIG_FIELDS:
        if hasattr(source, attr):
            target[attr] = getattr(source, attr)


def _flow_id_of(config: CrewConfig, log: logging.Logger) -> Optional[object]:
    """The saved flow a run executes: the config's ``flow_id``, else ``inputs``."""
    if hasattr(config, "flow_id") and config.flow_id:
        direct: object = config.flow_id
        log.info(
            "[run_crew_execution] Found flow_id in direct attribute: %s",
            direct,
        )
        return direct
    if (
        hasattr(config, "inputs")
        and config.inputs
        and isinstance(config.inputs, dict)
        and "flow_id" in config.inputs
    ):
        from_inputs: object = config.inputs["flow_id"]
        log.info("[run_crew_execution] Found flow_id in inputs dict: %s", from_inputs)
        return from_inputs
    return None
