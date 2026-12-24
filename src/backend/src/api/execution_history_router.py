"""
Router for execution history operations.

This module provides API endpoints for retrieving, managing, and deleting
execution history records and related data.
"""

from typing import Annotated, Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status

from src.config.settings import settings
from src.core.exceptions import BadRequestError, ForbiddenError, NotFoundError
from src.core.logger import LoggerManager
from src.dependencies.providers import GroupContextDep, RequestEmailDep, SessionDep
from src.schemas.execution_history import (
    DeleteResponse,
    ExecutionHistoryItem,
    ExecutionHistoryList,
    ExecutionOutputDebugList,
    ExecutionOutputList,
    UpdateExecutionResultRequest,
    UpdateExecutionResultResponse,
)
from src.services.execution.history import (
    ExecutionHistoryService,
    get_execution_history_service,
)
from src.services.groups.groups import GroupService
from src.services.groups.users import UserService
from src.utils.permissions import can_clear_workspace_history, check_role_in_context
from src.utils.user_context import GroupContext

# Get logger from the centralized logging system
logger = LoggerManager.get_instance().system

router = APIRouter(prefix="/executions", tags=["Execution History"])


@router.get("/history/debug-groups")
async def debug_execution_groups(
    session: SessionDep,
    user_email: RequestEmailDep,
) -> Dict[str, Any]:
    """
    Debug endpoint to see all unique group_ids in execution_history table
    and compare with user's groups.
    """
    if not settings.DEBUG_MODE:
        raise HTTPException(status_code=404)

    # Get all unique group_ids from execution_history table via service
    history_service = ExecutionHistoryService(session)
    all_group_ids = await history_service.get_execution_groups_with_counts()

    user_groups = []
    user_service = UserService(session)
    user = await user_service.get_or_create_user_by_email(user_email)
    if user:
        group_service = GroupService(session)
        groups = await group_service.get_user_groups(user.id)
        user_groups = [{"id": g.id, "name": g.name} for g in groups]

    return {
        "user_email": user_email,
        "user_groups": user_groups,
        "all_execution_groups": [
            {"group_id": gid, "execution_count": count} for gid, count in all_group_ids
        ],
        "total_unique_groups": len(all_group_ids),
    }


@router.get("/history/all-groups", response_model=ExecutionHistoryList)
async def get_all_groups_execution_history(
    session: SessionDep,
    user_email: RequestEmailDep,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    # Rows are summaries unless the caller opts in; the full payload is on
    # GET /executions/history/{execution_id}.
    include_payload: Annotated[bool, Query()] = False,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> ExecutionHistoryList:
    """
    Get execution history from all groups the user belongs to.

    This endpoint fetches executions from all groups where the user is a member,
    eliminating the need to switch between groups to see executions.

    Args:
        session: Database session
        limit: Maximum number of executions to return (1-100)
        offset: Pagination offset
        user_email: Caller identity from the shared resolver (401 if absent)
        service: ExecutionHistoryService instance

    Returns:
        ExecutionHistoryList with paginated execution history from all user's groups
    """
    # Get all groups the user belongs to
    user_service = UserService(session)
    user = await user_service.get_or_create_user_by_email(user_email)

    if not user:
        logger.warning(f"User not found for email {user_email}, returning empty list")
        return ExecutionHistoryList(executions=[], total=0, offset=offset, limit=limit)

    group_service = GroupService(session)
    user_groups = await group_service.get_user_groups(user.id)

    # Extract group IDs
    group_ids = [group.id for group in user_groups]

    logger.debug(f"User {user_email} belongs to {len(user_groups)} groups")

    personal_group_id = GroupContext.personal_workspace_id_of(user, user_email)
    if personal_group_id not in group_ids:
        group_ids.append(personal_group_id)

    logger.debug(
        f"Fetching executions for user {user_email} from {len(group_ids)} groups"
    )

    # Fetch executions from all groups
    result = await service.get_execution_history(
        limit, offset, group_ids=group_ids, include_payload=include_payload
    )

    logger.debug(f"Found {result.total} total executions across all groups")

    return result


@router.get("/history", response_model=ExecutionHistoryList)
async def get_execution_history(
    group_context: GroupContextDep,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    # Rows are summaries unless the caller opts in; the full payload is on
    # GET /executions/history/{execution_id}.
    include_payload: Annotated[bool, Query()] = False,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> ExecutionHistoryList:
    """
    Get a paginated list of execution history with group filtering.

    Args:
        limit: Maximum number of executions to return (1-100)
        offset: Pagination offset
        group_context: Group context for filtering
        service: ExecutionHistoryService instance

    Returns:
        ExecutionHistoryList with paginated execution history
    """
    return await service.get_execution_history(
        limit,
        offset,
        group_ids=group_context.group_ids,
        include_payload=include_payload,
    )


@router.head("/history/{execution_id}")
async def check_execution_exists(
    execution_id: int,
    group_context: GroupContextDep,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> Response:
    """
    Check if an execution exists by ID. This is a lightweight HEAD request
    that returns only status code without a response body.

    Args:
        execution_id: Database ID of the execution
        service: ExecutionHistoryService instance

    Returns:
        HTTP 200 OK if the execution exists, HTTP 404 Not Found otherwise
    """
    exists = await service.check_execution_exists(
        execution_id, group_ids=group_context.group_ids
    )
    if not exists:
        raise NotFoundError(f"Execution with ID {execution_id} not found")
    # Just return an empty response with 200 status
    return Response(status_code=status.HTTP_200_OK)


@router.get("/history/{execution_id}", response_model=ExecutionHistoryItem)
async def get_execution_by_id(
    execution_id: int,
    group_context: GroupContextDep,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> ExecutionHistoryItem:
    """
    Get execution details by ID with group filtering.

    Args:
        execution_id: Database ID of the execution
        group_context: Group context for filtering
        service: ExecutionHistoryService instance

    Returns:
        ExecutionHistoryItem with execution details
    """
    execution = await service.get_execution_by_id(
        execution_id, tenant_ids=group_context.group_ids
    )
    if not execution:
        raise NotFoundError(f"Execution with ID {execution_id} not found")
    return execution


@router.get("/{execution_id}/outputs", response_model=ExecutionOutputList)
async def get_execution_outputs(
    execution_id: str,
    group_context: GroupContextDep,
    limit: int = Query(1000, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> ExecutionOutputList:
    """
    Get outputs for an execution.

    Args:
        execution_id: String ID of the execution
        limit: Maximum number of outputs to return (1-5000)
        offset: Pagination offset
        service: ExecutionHistoryService instance

    Returns:
        ExecutionOutputList with paginated execution outputs
    """
    return await service.get_execution_outputs(
        execution_id, limit, offset, tenant_ids=group_context.group_ids
    )


@router.get("/{execution_id}/outputs/debug", response_model=ExecutionOutputDebugList)
async def get_execution_debug_outputs(
    execution_id: str,
    group_context: GroupContextDep,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> ExecutionOutputDebugList:
    """
    Get debug information about outputs for an execution.

    Args:
        execution_id: String ID of the execution
        service: ExecutionHistoryService instance

    Returns:
        ExecutionOutputDebugList with debug information
    """
    debug_info = await service.get_debug_outputs(
        execution_id, tenant_ids=group_context.group_ids
    )
    if not debug_info:
        raise NotFoundError(f"Execution with ID {execution_id} not found")
    return debug_info


@router.patch("/{job_id}/result", response_model=UpdateExecutionResultResponse)
async def update_execution_result(
    job_id: str,
    request: UpdateExecutionResultRequest,
    group_context: GroupContextDep,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> Dict[str, Any]:
    """
    Update the result data for an execution by job_id.

    Used by the Config Editor to persist edited pipeline configs back to the DB.

    Args:
        job_id: String ID (UUID) of the execution
        request: Contains the updated result dict
        group_context: Group context for tenant filtering
        service: ExecutionHistoryService instance

    Returns:
        UpdateExecutionResultResponse with success status
    """
    result = await service.update_result(
        job_id=job_id,
        result_data=request.result,
        group_ids=group_context.group_ids,
    )

    if not result["success"]:
        raise NotFoundError(f"Execution with job_id {job_id} not found")

    return result


@router.delete("/history", response_model=DeleteResponse)
async def delete_all_executions(
    group_context: GroupContextDep,
    job_id: Annotated[Optional[str], Query()] = None,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> DeleteResponse:
    """
    Delete all executions and their associated data in the selected workspace.

    Allowed roles: admin, or anyone in their own personal workspace. This also
    deletes the workspace's traces, logs and workflow-recipe library, the same
    bar as deleting every crew.

    It needs one selected workspace: with none, the scope is every workspace
    the caller belongs to, and one request must not wipe them all. A
    ``job_id`` query asks for one run, which this route would not honour, so it
    is refused rather than read as "delete everything".

    Returns:
        DeleteResponse with information about the deleted data
    """
    if not can_clear_workspace_history(group_context):
        raise ForbiddenError("Only admins can delete the whole run history")
    if job_id is not None:
        raise BadRequestError("Use DELETE /executions/{job_id} to delete one run")
    if len(group_context.group_ids or []) != 1:
        raise BadRequestError("Select a workspace before deleting its run history")
    return await service.delete_all_executions(group_ids=group_context.group_ids)


@router.delete("/history/{execution_id}", response_model=DeleteResponse)
async def delete_execution(
    execution_id: int,
    group_context: GroupContextDep,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> DeleteResponse:
    """
    Delete a specific execution and its associated data.

    Allowed roles: admin / editor.

    Args:
        execution_id: Database ID of the execution
        service: ExecutionHistoryService instance

    Returns:
        DeleteResponse with information about the deleted data
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only admins and editors can delete runs")
    result = await service.delete_execution(
        execution_id, group_ids=group_context.group_ids
    )
    if not result:
        raise NotFoundError(f"Execution with ID {execution_id} not found")
    return result


@router.delete("/{job_id}", response_model=DeleteResponse)
async def delete_execution_by_job_id(
    job_id: str,
    group_context: GroupContextDep,
    service: ExecutionHistoryService = Depends(get_execution_history_service),
) -> DeleteResponse:
    """
    Delete an execution by its job_id.

    Allowed roles: admin / editor.

    Args:
        job_id: String ID (UUID) of the execution
        service: ExecutionHistoryService instance

    Returns:
        DeleteResponse with information about the deleted data
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only admins and editors can delete runs")
    result = await service.delete_execution_by_job_id(
        job_id, group_ids=group_context.group_ids
    )
    if not result:
        raise NotFoundError(f"Execution with job_id {job_id} not found")
    return result
