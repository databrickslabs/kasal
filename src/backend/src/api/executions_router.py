"""
API router for execution-related operations.

This module provides API endpoints for creating and managing executions
of crews and flows, as well as utility operations like name generation.
"""

import uuid
from typing import Annotated, Any, Dict, Optional

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    Header,
    HTTPException,
    Query,
)

from src.config.settings import settings
from src.core.exceptions import ForbiddenError, NotFoundError
from src.core.logger import LoggerManager
from src.dependencies.providers import GroupContextDep, SessionDep
from src.schemas.execution import (
    CrewConfig,
    ExecutionCreateResponse,
    ExecutionNameGenerationRequest,
    ExecutionNameGenerationResponse,
    ExecutionResponse,
    ExecutionStatusResponse,
    StopExecutionRequest,
    StopExecutionResponse,
)
from src.schemas.execution_history import (
    CheckpointUnitDetail,
    ExecutionCheckpointResponse,
    ResumeExecutionRequest,
)
from src.services.execution.checkpointing.service import CheckpointService
from src.services.execution.config_adapter import get_execution_logger
from src.services.execution.service import ExecutionService
from src.services.flow_builder.flow_service import FlowService
from src.utils.permissions import check_role_in_context

# Get logger from the centralized logging system
logger = LoggerManager.get_instance().crew

# Create router
router = APIRouter(
    prefix="/executions",
    tags=["executions"],
)


# Dependency to get ExecutionService with explicit SessionDep
def get_execution_service(session: SessionDep) -> ExecutionService:
    """
    Factory function for ExecutionService with explicit session dependency.

    Args:
        session: Database session from FastAPI DI

    Returns:
        ExecutionService instance with injected session
    """
    return ExecutionService(session=session)


@router.post("", response_model=ExecutionCreateResponse)
async def create_execution(
    config: CrewConfig,
    background_tasks: BackgroundTasks,
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    group_context: GroupContextDep,
) -> ExecutionCreateResponse:
    """
    Create a new execution.

    Args:
        config: Configuration for the execution
        background_tasks: FastAPI background tasks
        service: Execution service (injected)
        group_context: Group context for permissions

    Returns:
        Dict with execution_id, status, and run_name
    """
    # Admins, editors and operators: every role may run (utils/permissions.py),
    # whatever the execution_type (a chat turn, a crew, a flow). What this
    # refuses is a caller with NO resolved role, for whom the resolver failed
    # closed (utils/user_context._least_privileged_role). Runs started inside
    # the server (schedules, triggers, chat generation) call the service.
    if not check_role_in_context(group_context, ["admin", "editor", "operator"]):
        raise ForbiddenError("Only admins, editors and operators can start a run")

    # Get appropriate logger based on config type (flow vs crew)
    exec_logger = get_execution_logger(
        config.model_dump() if hasattr(config, "model_dump") else {}
    )

    try:
        # Process flow_id if present
        if hasattr(config, "flow_id") and config.flow_id:
            exec_logger.info(f"Executing flow with ID: {config.flow_id}")

            # Convert string to UUID if necessary
            if isinstance(config.flow_id, str):
                try:
                    # Validate that it's a proper UUID
                    config.flow_id = uuid.UUID(config.flow_id)
                    exec_logger.info(f"Converted flow_id to UUID: {config.flow_id}")
                except ValueError as e:
                    exec_logger.error(f"Invalid flow_id format: {config.flow_id}")
                    raise ValueError(
                        f"Invalid flow_id format: {config.flow_id}. Must be a valid UUID."
                    ) from e

            # Only verify flow exists in database if nodes are NOT already provided in config
            # If nodes are provided, it's an unsaved flow being executed from the canvas
            has_nodes_in_config = (
                hasattr(config, "nodes") and config.nodes and len(config.nodes) > 0
            )

            if not has_nodes_in_config:
                # This is a saved flow being re-executed - verify it exists
                if service.session is None:  # always injected by get_execution_service
                    raise ValueError("ExecutionService has no session")
                flow_service = FlowService(service.session)
                try:
                    flow = await flow_service.get_flow_for_execution(
                        config.flow_id, group_context
                    )
                    # Never None here: without allow_unsaved a missing flow raises.
                    if flow is not None:
                        exec_logger.info(
                            f"Found flow in database: {flow.name} ({flow.id})"
                        )
                except HTTPException as he:
                    if he.status_code == 404:
                        exec_logger.error(f"Flow with ID {config.flow_id} not found")
                        raise ValueError(
                            f"Flow with ID {config.flow_id} not found"
                        ) from he
                    raise
            else:
                exec_logger.info(
                    f"Executing unsaved flow with {len(config.nodes or [])} nodes from canvas (flow_id={config.flow_id})"
                )

        # Log the incoming config to debug knowledge_sources
        exec_logger.info(
            f"[create_execution] Received config with agents_yaml: {hasattr(config, 'agents_yaml')}"
        )
        if hasattr(config, "agents_yaml") and config.agents_yaml:
            exec_logger.info(
                f"[create_execution] agents_yaml has {len(config.agents_yaml)} agents"
            )
            for agent_id, agent_data in config.agents_yaml.items():
                exec_logger.info(
                    f"[create_execution] Agent {agent_id} keys: {list(agent_data.keys())}"
                )
                if "knowledge_sources" in agent_data:
                    ks = agent_data["knowledge_sources"]
                    exec_logger.info(
                        f"[create_execution] Agent {agent_id} has {len(ks)} knowledge_sources: {ks}"
                    )
                else:
                    exec_logger.debug(
                        f"[create_execution] Agent {agent_id} has NO knowledge_sources"
                    )

        # Use the injected service
        # Delegate all business logic to the service
        result = await service.create_execution(
            config=config,
            background_tasks=background_tasks,
            group_context=group_context,
        )

        # Return the result as an API response
        return ExecutionCreateResponse(**result)

    except HTTPException:
        # Re-raise HTTP exceptions (like 409 conflicts) as-is
        raise


@router.get("/health", response_model=None)
async def health_check() -> Dict[str, Any]:
    """Health check endpoint."""
    return {"status": "healthy"}


@router.get("/debug-context", response_model=None)
async def debug_context(group_context: GroupContextDep) -> Dict[str, Any]:
    """Debug endpoint to check group context extraction."""
    if not settings.DEBUG_MODE:
        raise HTTPException(status_code=404)
    return {
        "group_ids": group_context.group_ids,
        "group_email": group_context.group_email,
        "email_domain": group_context.email_domain,
        "has_access_token": bool(group_context.access_token),
    }


@router.get("/{execution_id}", response_model=ExecutionResponse)
async def get_execution_status(
    execution_id: str,
    group_context: GroupContextDep,
    db: SessionDep,
    # Opt-out for callers that need only status/metadata (session previews,
    # status polls). A run's result is its full deliverable and can be MBs;
    # the default stays True so existing callers are unchanged.
    include_result: Annotated[bool, Query()] = True,
) -> ExecutionResponse:
    """
    Get the status of a specific execution with group filtering.

    Args:
        execution_id: ID of the execution to get status for
        group_context: Group context for filtering
        include_result: When False, the ``result`` field is omitted (null).

    Returns:
        ExecutionResponse with execution details
    """
    # Create service instance and use method to get execution data with group filtering
    service = ExecutionService(session=db)
    execution_data = await service.get_execution_status(
        execution_id, group_ids=group_context.group_ids
    )

    if not execution_data:
        raise NotFoundError("Execution not found")

    if not include_result:
        execution_data["result"] = None
        return ExecutionResponse(**execution_data)

    # Process result field if needed
    if execution_data.get("result") and isinstance(execution_data["result"], str):
        try:
            # Try to parse as JSON
            import json

            execution_data["result"] = json.loads(execution_data["result"])
        except json.JSONDecodeError:
            # If not valid JSON, wrap in a dict to satisfy the schema
            execution_data["result"] = {"value": execution_data["result"]}

    # If result is a list, convert it to a dictionary to match the schema
    if execution_data.get("result") and isinstance(execution_data["result"], list):
        execution_data["result"] = {"items": execution_data["result"]}

    # If result is a boolean, convert it to a dictionary to match the schema
    if execution_data.get("result") and isinstance(execution_data["result"], bool):
        execution_data["result"] = {"success": execution_data["result"]}

    # If result is not a dict at this point, set it to an empty dict
    if execution_data.get("result") is not None and not isinstance(
        execution_data["result"], dict
    ):
        execution_data["result"] = {}

    # Return the execution data
    return ExecutionResponse(**execution_data)


@router.get("", response_model=list[ExecutionResponse])
async def list_executions(
    group_context: GroupContextDep,
    db: SessionDep,
    # The workspace explicitly selected by the client (frontend sends the
    # active workspace in the `group_id` header). get_group_context has
    # already validated that the caller is authorized for this value.
    x_group_id: Annotated[Optional[str], Header(alias="group_id")] = None,
    # Bounded: an unbounded limit let any client pull the entire table
    # (megabytes of result JSON) in one request on the most-polled endpoint.
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    # Rows are summaries (no result/inputs, a short result_preview). The full
    # payload belongs to GET /executions/{execution_id}; this opt-in exists for
    # a caller that genuinely needs it in bulk.
    include_payload: Annotated[bool, Query()] = False,
) -> list[ExecutionResponse]:
    """
    List executions for the explicitly selected workspace only.

    Tenant isolation here is authoritative on the backend and must not rely on
    client-side filtering. group_context.group_ids can be the UNION of every
    workspace the user belongs to (when no workspace is selected, or when the
    personal workspace is selected, see GroupContext.from_email). Filtering on
    that union would leak runs across the user's other workspaces. Instead we
    scope strictly to the single selected workspace (the validated `group_id`
    header) and fail closed (empty result) when no workspace is selected.

    Args:
        group_context: Group context (carries the authorized group_ids)
        x_group_id: The selected workspace from the `group_id` header
        limit: Maximum number of executions to return (default: 50)
        offset: Number of executions to skip (default: 0)

    Returns:
        List of ExecutionResponse objects
    """
    # Scope strictly to the selected workspace. get_group_context raises 403
    # for an unauthorized group_id, so any value present here is authorized;
    # the membership check is defensive. No selection -> fail closed.
    authorized_group_ids = group_context.group_ids or []
    if x_group_id and x_group_id in authorized_group_ids:
        effective_group_ids = [x_group_id]
    else:
        effective_group_ids = []
        if x_group_id:
            logger.warning(
                f"list_executions: selected group_id '{x_group_id}' not in authorized "
                f"groups {authorized_group_ids} - returning no results"
            )
        else:
            logger.info("list_executions: no workspace selected - returning no results")

    # Create service instance and use the list_executions method with group filtering only
    service = ExecutionService(session=db)
    executions_list = await service.list_executions(
        group_ids=effective_group_ids,
        user_email=None,  # Don't filter by user - show all executions in the selected workspace
        limit=limit,
        offset=offset,
        include_payload=include_payload,
    )

    logger.info(
        f"ExecutionService returned {len(executions_list)} executions for user "
        f"{group_context.group_email} in workspace {x_group_id}"
    )

    # Process results before converting to response models
    processed_executions = []
    for execution_data in executions_list:
        # Check if result exists and is a string - try to convert it to a dict
        if execution_data.get("result") and isinstance(execution_data["result"], str):
            try:
                # Try to parse as JSON
                import json

                execution_data["result"] = json.loads(execution_data["result"])
            except json.JSONDecodeError:
                # If not valid JSON, wrap in a dict to satisfy the schema
                execution_data["result"] = {"value": execution_data["result"]}
        # If result is a list, convert it to a dictionary to match the schema
        if execution_data.get("result") and isinstance(execution_data["result"], list):
            execution_data["result"] = {"items": execution_data["result"]}
        # If result is a boolean, convert it to a dictionary to match the schema
        if execution_data.get("result") and isinstance(execution_data["result"], bool):
            execution_data["result"] = {"success": execution_data["result"]}
        # If result is not a dict at this point, set it to an empty dict
        if execution_data.get("result") is not None and not isinstance(
            execution_data["result"], dict
        ):
            execution_data["result"] = {}
        processed_executions.append(execution_data)

    # Convert to response models
    return [
        ExecutionResponse(**execution_data) for execution_data in processed_executions
    ]


@router.post("/generate-name", response_model=ExecutionNameGenerationResponse)
async def generate_execution_name(
    request: ExecutionNameGenerationRequest,
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    group_context: GroupContextDep,
) -> Dict[str, str]:
    """
    Generate a descriptive name for an execution based on agents and tasks configuration.

    This endpoint analyzes the given agent and task configurations and generates
    a short, memorable name (2-4 words) that captures the essence of the execution.
    """
    return await service.generate_execution_name(request, group_context)


@router.post("/{execution_id}/stop", response_model=StopExecutionResponse)
async def stop_execution(
    execution_id: str,
    request: StopExecutionRequest,
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    group_context: GroupContextDep,
    db: SessionDep,
) -> StopExecutionResponse:
    """
    Stop a running execution.
    Only Admins and Editors can stop executions.

    This endpoint allows graceful or forceful stopping of an execution.
    Graceful stop will try to complete the current task before stopping.
    Force stop will immediately terminate the execution.

    Args:
        execution_id: The ID of the execution to stop
        request: Stop request details including stop type and reason
        group_context: Group context for access control
        db: Database session

    Returns:
        StopExecutionResponse with status and partial results if available
    """
    # Check permissions - only admins and editors can stop executions
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only admins and editors can stop executions")

    # Verify execution exists and user has access via service layer
    execution_data = await service.get_execution_status(
        execution_id, group_ids=group_context.group_ids
    )

    if not execution_data:
        raise NotFoundError(f"Execution {execution_id} not found")

    # Check if execution is in a stoppable state (case-insensitive)
    current_status = execution_data.get("status", "")
    status_upper = current_status.upper() if current_status else ""
    if status_upper not in ["RUNNING", "PREPARING"]:
        return StopExecutionResponse(
            execution_id=execution_id,
            status=current_status,
            message=f"Execution is not running (current status: {current_status})",
            partial_results=execution_data.get("result"),
        )

    # Call the stop service method
    stop_result = await service.stop_execution(
        execution_id=execution_id,
        stop_type=request.stop_type,
        reason=request.reason,
        requested_by=group_context.group_email,
        preserve_partial_results=request.preserve_partial_results,
        db=db,
    )

    return StopExecutionResponse(**stop_result)


# ---------------------------------------------------------------------------
# Checkpoints.
#
# These hang off /executions rather than /flows because a checkpoint belongs to
# an EXECUTION, not to the thing that was executed. The flow-scoped endpoints in
# flows_router.py are the older, narrower form and are now thin deprecated
# aliases over the same service; crews never had an equivalent at all, which is
# precisely the gap this closes.
# ---------------------------------------------------------------------------


def get_checkpoint_service(session: SessionDep) -> CheckpointService:
    """Factory for CheckpointService with an explicit session dependency."""
    return CheckpointService(session)


CheckpointServiceDep = Annotated[CheckpointService, Depends(get_checkpoint_service)]


@router.get("/{execution_id}/checkpoints", response_model=ExecutionCheckpointResponse)
async def get_execution_checkpoint(
    execution_id: str,
    service: CheckpointServiceDep,
    group_context: GroupContextDep,
) -> ExecutionCheckpointResponse:
    """
    Get an execution's checkpoint: which units completed and what they produced.

    Works for crew and flow executions alike — a unit is a task for a crew and a
    crew for a flow. Outputs come back as previews; fetch a single unit for its
    full output, because a checkpoint can hold half a megabyte per unit.

    Args:
        execution_id: The job_id of the execution
        service: Checkpoint service (injected)
        group_context: Group context for tenant isolation

    Returns:
        ExecutionCheckpointResponse describing the checkpoint

    Raises:
        NotFoundError: The execution does not exist, is outside the caller's
            groups, or has no checkpoint
    """
    checkpoint = await service.get_checkpoint(execution_id, group_context)
    if not checkpoint:
        raise NotFoundError(f"No checkpoint found for execution {execution_id}")
    return ExecutionCheckpointResponse(**checkpoint)


@router.get(
    "/{execution_id}/checkpoints/{unit_key}", response_model=CheckpointUnitDetail
)
async def get_execution_checkpoint_unit(
    execution_id: str,
    unit_key: str,
    service: CheckpointServiceDep,
    group_context: GroupContextDep,
) -> CheckpointUnitDetail:
    """
    Get one checkpoint unit with its full stored output.

    Args:
        execution_id: The job_id of the execution
        unit_key: Unit identity — task index for a crew, crew sequence for a flow
        service: Checkpoint service (injected)
        group_context: Group context for tenant isolation

    Returns:
        CheckpointUnitDetail including the full output
    """
    unit = await service.get_unit(execution_id, unit_key, group_context)
    if not unit:
        raise NotFoundError(
            f"No checkpoint unit '{unit_key}' for execution {execution_id}"
        )
    return CheckpointUnitDetail(**unit)


@router.delete("/{execution_id}/checkpoints", response_model=None)
async def expire_execution_checkpoint(
    execution_id: str,
    service: CheckpointServiceDep,
    group_context: GroupContextDep,
) -> Dict[str, Any]:
    """
    Expire an execution's checkpoint so it stops offering itself as resumable.

    The recorded units are NOT deleted: expiring is a listing decision, and
    keeping the outputs means an operator can still inspect what the failed run
    produced. Admins and editors only, matching resume.

    Args:
        execution_id: The job_id of the execution
        service: Checkpoint service (injected)
        group_context: Group context for access control

    Returns:
        Success message
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only admins and editors can expire checkpoints")

    if not await service.expire(execution_id, group_context):
        raise NotFoundError(f"Execution {execution_id} not found")

    return {"status": "success", "message": "Checkpoint expired successfully"}


@router.post("/{execution_id}/resume", response_model=ExecutionCreateResponse)
async def resume_execution(
    execution_id: str,
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    group_context: GroupContextDep,
    request: Optional[ResumeExecutionRequest] = None,
) -> ExecutionCreateResponse:
    """
    Resume a crashed or stopped execution from its checkpoint.

    Only Admins and Editors can resume executions, and the execution must be in
    a terminal-failed state (FAILED/STOPPED/CANCELLED). Completed units recorded
    during the original run are restored and work continues from the first
    incomplete one; if no checkpoint was recorded, the run starts from scratch.

    Resuming creates a NEW execution linked to the original by
    resumed_from_execution_id rather than re-running the old record in place, so
    the failed run stays failed. That keeps the audit trail append-only, makes
    each attempt's token cost attributable to itself, and stops a resumed run's
    traces and logs from interleaving with the crashed attempt's under one
    job_id.

    Args:
        execution_id: The job_id of the execution to resume
        service: Execution service (injected)
        group_context: Group context for access control
        request: Optional body; ``from_unit`` rewinds further back than the
            crash point to redo work

    Returns:
        ExecutionCreateResponse for the NEW execution
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only admins and editors can resume executions")

    try:
        result = await service.resume_execution(
            execution_id=execution_id,
            group_context=group_context,
            from_unit=request.from_unit if request else None,
        )
    except ValueError as e:
        message = str(e)
        if "not found" in message:
            raise NotFoundError(message) from e
        raise HTTPException(status_code=409, detail=message) from e

    return ExecutionCreateResponse(
        execution_id=result["execution_id"],
        status=result["status"],
        run_name=result["run_name"],
    )


@router.post("/{execution_id}/force-stop", response_model=StopExecutionResponse)
async def force_stop_execution(
    execution_id: str, group_context: GroupContextDep, db: SessionDep
) -> StopExecutionResponse:
    """
    Force stop a running execution immediately.

    This is a convenience endpoint that calls the stop endpoint with force=true.
    Use this when an execution is not responding to graceful stop.

    Args:
        execution_id: The ID of the execution to force stop
        group_context: Group context for access control
        db: Database session

    Returns:
        StopExecutionResponse with status
    """
    from src.schemas.execution import StopType

    request = StopExecutionRequest(
        stop_type=StopType.FORCE,
        reason="Force stop requested by user",
        preserve_partial_results=True,
    )

    # Create service instance
    service = ExecutionService(session=db)

    return await stop_execution(
        execution_id=execution_id,
        request=request,
        service=service,
        group_context=group_context,
        db=db,
    )


@router.get("/{execution_id}/status", response_model=ExecutionStatusResponse)
async def get_execution_status_simple(
    execution_id: str, group_context: GroupContextDep, db: SessionDep
) -> ExecutionStatusResponse:
    """
    Get the current status of an execution.

    This endpoint returns detailed status information including whether
    the execution is currently being stopped.

    Args:
        execution_id: The ID of the execution
        group_context: Group context for access control
        db: Database session

    Returns:
        ExecutionStatusResponse with current status and progress
    """
    # Get detailed execution status via service layer
    service = ExecutionService(session=db)
    status_detail = await service.get_execution_status_detail(
        execution_id, group_ids=group_context.group_ids
    )

    if not status_detail:
        raise NotFoundError(f"Execution {execution_id} not found")

    return ExecutionStatusResponse(
        execution_id=execution_id,
        status=status_detail["status"],
        is_stopping=status_detail.get("is_stopping", False),
        stopped_at=status_detail.get("stopped_at"),
        stop_reason=status_detail.get("stop_reason"),
        progress=status_detail.get("progress"),
    )
