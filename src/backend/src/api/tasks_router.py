import logging
from typing import Annotated, List, Sequence, Union

from fastapi import APIRouter, Depends, HTTPException, Path, status

from src.core.exceptions import KasalError
from src.dependencies.providers import (
    GroupContextDep,
    SessionDep,
    ToolSecretsVisibleDep,
)
from src.models.task import Task as TaskModel
from src.schemas.task import Task as TaskSchema
from src.schemas.task import TaskCreate, TaskUpdate
from src.services.catalog.secret_view import masked_response
from src.services.catalog.tasks import TaskService
from src.utils.permissions import check_role_in_context
from src.utils.sensitive_data_utils import safe_log_tool_configs

#: Task fields that may hold credentials: tool overrides, and the volume
#: callback's PAT, saved in callback_config and again in config.callback_config.
_SECRET_FIELDS = ("tool_configs", "callback_config", "config")

router = APIRouter(
    prefix="/tasks",
    tags=["tasks"],
    responses={404: {"description": "Not found"}},
)

# Set up logging
logger = logging.getLogger(__name__)


async def get_task_service(session: SessionDep) -> TaskService:
    """
    Dependency provider for TaskService.

    Creates service with properly injected session following the pattern:
    Router → Service → Repository → DB

    Args:
        session: Database session from FastAPI DI

    Returns:
        TaskService instance with injected session
    """
    return TaskService(session=session)


# Type alias for cleaner function signatures
TaskServiceDep = Annotated[TaskService, Depends(get_task_service)]


@router.post("", response_model=TaskSchema, status_code=status.HTTP_201_CREATED)
async def create_task(
    task_in: TaskCreate,
    service: TaskServiceDep,
    group_context: GroupContextDep,
) -> TaskModel:
    """
    Create a new task with group isolation.
    Only Editors and Admins can create tasks.

    Args:
        task_in: Task data for creation
        service: Task service injected by dependency
        group_context: Group context from headers

    Returns:
        Created task
    """
    # Check permissions - only editors and admins can create tasks
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only editors and admins can create tasks",
        )

    try:
        return await service.create_with_group(task_in, group_context)
    except KasalError:
        raise  # a refusal written for the client (e.g. 422 unknown agent)
    except Exception as e:
        logger.exception("Error creating task")
        raise HTTPException(status_code=500, detail="Error creating task") from e


@router.get("", response_model=List[TaskSchema])
async def list_tasks(
    service: TaskServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> Sequence[Union[TaskModel, TaskSchema]]:
    """
    Retrieve all tasks for the current group.

    Any member (Operator / Editor / Admin). Stored credentials are masked for
    members without builder rights.

    Args:
        service: Task service injected by dependency
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials

    Returns:
        List of tasks for the current group
    """
    try:
        tasks = await service.find_by_group(group_context)
    except Exception as e:
        logger.exception("Error listing tasks")
        raise HTTPException(status_code=500, detail="Error listing tasks") from e
    if secrets_visible:
        return tasks
    return [masked_response(TaskSchema, t, _SECRET_FIELDS) for t in tasks]


@router.get("/{task_id}", response_model=TaskSchema)
async def get_task(
    task_id: Annotated[str, Path(title="The ID of the task to get")],
    service: TaskServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> Union[TaskModel, TaskSchema]:
    """
    Get a specific task by ID with group isolation.

    Any member (Operator / Editor / Admin). Stored credentials are masked for
    members without builder rights.

    Args:
        task_id: ID of the task to get
        service: Task service injected by dependency
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials

    Returns:
        Task if found and belongs to user's group

    Raises:
        HTTPException: If task not found or not authorized
    """
    try:
        task = await service.get_with_group_check(task_id, group_context)
        if not task:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Task not found",
            )

        # Debug logging for tool_configs (with sensitive data masked)
        if hasattr(task, "tool_configs"):
            logger.info(
                f"GET task {task_id} - {safe_log_tool_configs(task.tool_configs)}"
            )
        else:
            logger.warning(f"GET task {task_id} - no tool_configs attribute found")

        if secrets_visible:
            return task
        return masked_response(TaskSchema, task, _SECRET_FIELDS)
    except HTTPException as he:
        raise he
    except Exception as e:
        logger.exception("Error getting task")
        raise HTTPException(status_code=500, detail="Error getting task") from e


@router.put("/{task_id}/full", response_model=TaskSchema)
async def update_task_full(
    task_id: Annotated[str, Path(title="The ID of the task to update")],
    task_in: dict,
    service: TaskServiceDep,
    group_context: GroupContextDep,
) -> TaskModel:
    """
    Update all fields of an existing task with group isolation.
    Only Editors and Admins can update tasks.

    Args:
        task_id: ID of the task to update
        task_in: Full task data for update
        service: Task service injected by dependency
        group_context: Group context from headers

    Returns:
        Updated task

    Raises:
        HTTPException: If task not found or not authorized
    """
    # Check permissions - only editors and admins can update tasks
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only editors and admins can update tasks",
        )

    try:
        task = await service.update_full_with_group_check(
            task_id, task_in, group_context
        )
        if not task:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Task not found",
            )
        return task
    except HTTPException:
        # Re-raise HTTP exceptions (like 404) without modification
        raise
    except Exception as e:
        logger.exception("Error updating task")
        raise HTTPException(status_code=500, detail="Error updating task") from e


@router.put("/{task_id}", response_model=TaskSchema)
async def update_task(
    task_id: Annotated[str, Path(title="The ID of the task to update")],
    task_in: TaskUpdate,
    service: TaskServiceDep,
    group_context: GroupContextDep,
) -> TaskModel:
    """
    Update an existing task with partial data and group isolation.
    Only Editors and Admins can update tasks.

    Args:
        task_id: ID of the task to update
        task_in: Task data for update
        service: Task service injected by dependency
        group_context: Group context from headers

    Returns:
        Updated task

    Raises:
        HTTPException: If task not found or not authorized
    """
    # Check permissions - only editors and admins can update tasks
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only editors and admins can update tasks",
        )

    try:
        task = await service.update_with_group_check(task_id, task_in, group_context)
        if not task:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Task not found",
            )
        return task
    except HTTPException:
        # Re-raise HTTP exceptions (like 404) without modification
        raise
    except Exception as e:
        logger.exception("Error updating task")
        raise HTTPException(status_code=500, detail="Error updating task") from e


@router.delete("/{task_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_task(
    task_id: Annotated[str, Path(title="The ID of the task to delete")],
    service: TaskServiceDep,
    group_context: GroupContextDep,
) -> None:
    """
    Delete a task with group isolation.
    Only Editors and Admins can delete tasks.

    Args:
        task_id: ID of the task to delete
        service: Task service injected by dependency
        group_context: Group context from headers

    Raises:
        HTTPException: If task not found or not authorized
    """
    # Check permissions - only editors and admins can delete tasks
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only editors and admins can delete tasks",
        )

    try:
        deleted = await service.delete_with_group_check(task_id, group_context)
        if not deleted:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Task not found",
            )
    except HTTPException:
        # Re-raise HTTP exceptions (like 404) without modification
        raise
    except Exception as e:
        logger.exception("Error deleting task")
        raise HTTPException(status_code=500, detail="Error deleting task") from e


@router.delete("", status_code=status.HTTP_204_NO_CONTENT)
async def delete_all_tasks(
    service: TaskServiceDep,
    group_context: GroupContextDep,
) -> None:
    """
    Delete all tasks for the current group.
    Only Admins can delete all tasks.

    Args:
        service: Task service injected by dependency
        group_context: Group context from headers
    """
    # Check permissions - only admins can delete all tasks
    if not check_role_in_context(group_context, ["admin"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can delete all tasks",
        )

    try:
        await service.delete_all_for_group(group_context)
    except Exception as e:
        logger.exception("Error deleting all tasks")
        raise HTTPException(status_code=500, detail="Error deleting all tasks") from e
