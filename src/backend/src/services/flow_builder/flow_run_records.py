"""Before a flow run starts: its definition authorized, and its execution record.

A saved definition is authorized for the caller before it runs, and a run sent
without nodes runs the saved ones. The execution record is a resumed one or a
new one: a checkpoint resume either has its own record already (a NEW execution seeded
from the old one) or continues the source run in place (the HITL path). Every
other run gets a new record, written on a private connection so the flow
subprocess's trace writer can see it.
"""

import uuid
from dataclasses import dataclass
from typing import Optional, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError, NotFoundError
from src.core.logger import LoggerManager
from src.models.execution_history import ExecutionHistory
from src.repositories.flow_repository import FlowRepository
from src.schemas.flow_execution import FlowExecutionStatus
from src.services.execution.stored_inputs import strip_run_credentials
from src.services.flow_builder.backend_flow import BackendFlow
from src.services.flow_builder.execution_service import FlowExecutionService
from src.services.flow_builder.flow_run_config import (
    ensure_starting_points,
    log_saved_flow_config,
)
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().flow


class RunnerPort(Protocol):
    """What these steps read off the runner, and only when a step needs it."""

    @property
    def db(self) -> AsyncSession: ...

    @property
    def flow_repo(self) -> FlowRepository: ...

    @property
    def flow_execution_service(self) -> FlowExecutionService: ...


@dataclass(frozen=True)
class RunRequest:
    """The run a record is wanted for."""

    flow_id: Optional[uuid.UUID]
    job_id: str
    run_name: Optional[str]
    config: dict[str, object]
    group_id: Optional[str]
    group_context: Optional[GroupContext]


async def authorize_and_hydrate(
    runner: RunnerPort,
    flow_id: Optional[uuid.UUID],
    config: dict[str, object],
    group_context: Optional[GroupContext],
) -> None:
    """Authorize a saved definition; a run sent without nodes runs the saved ones.

    Authorizes saved definitions even when an earlier layer supplied nodes.
    Canvas flows may carry a new UUID before their first save.
    """
    nodes = config.get("nodes", [])
    if flow_id is not None:
        flow = await runner.flow_repo.get(flow_id)
        if flow is not None:
            from src.services.flow_builder.flow_service import FlowService

            FlowService.require_execution_access(flow, group_context)
        elif not nodes:
            raise NotFoundError(
                detail="Flow not found",
            )

        if not nodes and flow is not None:
            config["nodes"] = nodes = flow.nodes
            config["edges"] = flow.edges
            config["flow_config"] = flow.flow_config

    # Validate nodes if this is a dynamic flow (no flow_id) or we have nodes in config
    if flow_id is None and (not nodes or not isinstance(nodes, list)):
        logger.error("No valid nodes provided for dynamic flow. Got: %s", type(nodes))
        raise BadRequestError(
            detail="No valid nodes provided for dynamic flow. Nodes must be a non-empty array.",
        )


async def prepare_saved_flow(
    backend_flow: BackendFlow, config: dict[str, object]
) -> None:
    """Hydrate a saved flow run without nodes; make sure it has starting points."""
    # Log what we have in the config BEFORE loading from database
    log_saved_flow_config(config)
    if not config.get("nodes"):
        from src.services.flow_builder.saved_flow_config import hydrate_saved_flow

        await hydrate_saved_flow(backend_flow, config)
    # CRITICAL: Ensure flow_config has startingPoints before execution
    ensure_starting_points(config)
    # If config is provided, update the backend flow's config
    if config:
        logger.info("Updating flow config with provided configuration")
        backend_flow.config.update(config)


async def execution_record(runner: RunnerPort, request: RunRequest) -> ExecutionHistory:
    """The run's execution record: the resumed one, else a new one."""
    config = request.config
    # "auto" anywhere in the flow becomes one enabled model for the run.
    from src.services.execution.config import run_freeze

    auto = await run_freeze.resolve_mapping(config, runner.db, request.group_context)

    # The stored record drops the credentials; the flow body gets them.
    sanitized_config = strip_run_credentials(config)

    # Check if this is a resume scenario - if so, use existing execution record
    resume_from_execution_id = (
        config.get("resume_from_execution_id") if config else None
    )
    if resume_from_execution_id:
        return await _resumed_record(runner.db, resume_from_execution_id, request)

    # NEW EXECUTION: Create a flow execution record via service layer.
    # create_execution writes the row on a PRIVATE connection (see its
    # docstring): the flow runs in a subprocess whose OTel trace writer
    # inserts execution_trace rows keyed by job_id (FK ->
    # executionhistory.job_id). On SQLite the request session rides the
    # shared StaticPool connection and the subprocess's own connection
    # can't reliably see this just-committed row, so every trace batch
    # failed "FOREIGN KEY constraint failed" (crew already avoids this
    # via ExecutionStatusService.create_execution's isolated session).
    execution = await runner.flow_execution_service.create_execution(
        flow_id=request.flow_id,  # None for ad-hoc executions, UUID for saved flows
        job_id=request.job_id,
        run_name=request.run_name,
        config=sanitized_config,
        group_id=request.group_id,
    )
    logger.info(
        "Created flow execution record with ID %s for group %s",
        execution.id,
        request.group_id,
    )
    run_freeze.record(auto, request.job_id, request.group_context)
    return execution


async def _resumed_record(
    db: AsyncSession, resume_from_execution_id: object, request: RunRequest
) -> ExecutionHistory:
    """The execution record a resumed run continues, set back to RUNNING."""
    # Runs are ExecutionService's domain.
    from src.services.execution.run_records import RunRecordService
    from src.services.flow_builder.resume_authorization import (
        get_owned_resume_source,
        require_run_owner,
    )

    exec_service = RunRecordService(db)
    caller_groups = getattr(request.group_context, "group_ids", None)
    caller_groups = caller_groups or ([request.group_id] if request.group_id else [])
    # Raises NotFoundError when the caller owns no such run.
    source: ExecutionHistory = await get_owned_resume_source(
        exec_service, resume_from_execution_id, caller_groups
    )

    # A record may ALREADY exist for THIS job_id, because a checkpoint resume
    # deliberately creates a NEW execution seeded from an old one before handing
    # over. When it does, that is this run's own record — use it and leave the
    # source alone.
    #
    # Reusing the SOURCE row here is what made a resume look like two jobs: the
    # finished run it was resumed from got flipped back to RUNNING and never
    # reached a terminal status again.
    own_execution = await exec_service.get_run_by_job_id(str(request.job_id))
    if own_execution is not None:
        require_run_owner(own_execution, caller_groups)
        await _set_running(db, own_execution)
        logger.info(
            "🔄 RESUME: using this run's own execution record %s for job %s; "
            "source %s left untouched",
            own_execution.id,
            request.job_id,
            resume_from_execution_id,
        )
        return own_execution

    # LEGACY IN-PLACE RESUME: no record for this job_id, so the caller means
    # "continue that other run under its record". This is the HITL path —
    # HITLApproval.execution_id is a FK to executionhistory.job_id — and it
    # genuinely resumes the SAME run. Older callers may pass the integer PK, so
    # the source was looked up by job_id first and then by id.
    logger.info(
        "🔄 RESUME: Reusing existing execution for execution_id=%s",
        resume_from_execution_id,
    )
    await _set_running(db, source)
    logger.info(
        "🔄 RESUME: Found existing execution with ID %s, status set to RUNNING",
        source.id,
    )
    return source


async def _set_running(db: AsyncSession, execution: ExecutionHistory) -> None:
    execution.status = FlowExecutionStatus.RUNNING.value
    await db.commit()
