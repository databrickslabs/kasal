"""
API router for group management.

Provides endpoints for manual group creation and user assignment.
This is the admin interface for the simple multi-group foundation.
"""

from typing import Annotated, List

from fastapi import APIRouter, Depends, HTTPException, status

from src.config.settings import settings
from src.core.exceptions import ForbiddenError, NotFoundError
from src.core.logger import LoggerManager
from src.dependencies.admin_auth import (
    AdminUserDep,
    AuthenticatedUserDep,
    SystemAdminUserDep,
)
from src.dependencies.providers import GroupContextDep, SessionDep
from src.models.user import User
from src.schemas.group import (
    GroupContextResponse,
    GroupCreateRequest,
    GroupDuplicateRequest,
    GroupResponse,
    GroupStatsResponse,
    GroupUpdateRequest,
    GroupUserCreateRequest,
    GroupUserResponse,
    GroupUserUpdateRequest,
    GroupWithRoleResponse,
)
from src.services.groups.duplication import GroupDuplicationService
from src.services.groups.groups import GroupService
from src.services.groups.users import UserService
from src.utils.permissions import check_role_in_context

logger = LoggerManager.get_instance().api

router = APIRouter(
    prefix="/groups",
    tags=["groups"],
    responses={404: {"description": "Not found"}},
)


# Dependency to get GroupService with explicit SessionDep
def get_group_service(session: SessionDep) -> GroupService:
    """
    Factory function for GroupService with explicit session dependency.

    Args:
        session: Database session from FastAPI DI

    Returns:
        GroupService instance with injected session
    """
    return GroupService(session)


def get_duplication_service(session: SessionDep) -> GroupDuplicationService:
    return GroupDuplicationService(session)


@router.post("/{group_id}/duplicate", response_model=GroupResponse, status_code=201)
async def duplicate_group(
    group_id: str,
    payload: GroupDuplicateRequest,
    service: Annotated[GroupDuplicationService, Depends(get_duplication_service)],
    admin_user: SystemAdminUserDep,
) -> GroupResponse:
    """Duplicate teamspace configuration, including saved credentials (system admins only)."""
    return await service.duplicate(group_id, payload, admin_user)


async def _verify_group_admin(
    service: GroupService, current_user: User, group_id: str
) -> None:
    """
    Authorize a group-scoped admin action against the TARGET group.

    SECURITY: System admins may manage any group. Any other caller must hold
    the 'admin' role in THIS specific group_id. This deliberately does NOT use
    check_role_in_context / highest_role (which only reflect the caller's own
    selected workspace), so that an admin of group A cannot mutate group B
    (cross-tenant takeover). Mirrors the per-group check in list_group_users.

    Raises:
        ForbiddenError: If the caller is not a system admin and is not an admin
            of the target group.
    """
    if getattr(current_user, "is_system_admin", False):
        return

    membership = await service.get_user_group_membership(current_user.id, group_id)
    if not membership or str(membership.role).lower() != "admin":
        raise ForbiddenError(
            "You must be an administrator of this workspace to perform this action"
        )


@router.get("/my-groups", response_model=List[GroupWithRoleResponse])
async def list_my_groups(
    service: Annotated[GroupService, Depends(get_group_service)],
    current_user: AuthenticatedUserDep,
    group_context: GroupContextDep,
) -> List[GroupWithRoleResponse]:
    """
    List groups the current user belongs to with their role in each group.

    This endpoint allows users to see all groups they are members of,
    including their role in each group.
    """
    # Use injected service

    # Full membership rows: role plus the per-surface capability overrides.
    memberships = await service.get_user_memberships(current_user.id)

    # Convert to response objects with user counts, roles and EFFECTIVE
    # capabilities (override wins; otherwise derived from the role —
    # operator is chat-only by default).
    response_groups = []
    for membership in memberships:
        group = membership.group
        user_role = membership.role
        role_default = str(user_role or "").lower() != "operator"
        user_count = await service.get_group_user_count(group.id)

        group_dict = {
            "id": group.id,
            "name": group.name,
            "status": group.status,
            "description": group.description,
            "auto_created": group.auto_created,
            "created_by_email": group.created_by_email,
            "created_at": group.created_at,
            "updated_at": group.updated_at,
            "user_count": user_count,
            "user_role": user_role,
            "allow_agent_builder": (
                membership.allow_agent_builder
                if membership.allow_agent_builder is not None
                else role_default
            ),
            "allow_flow_builder": (
                membership.allow_flow_builder
                if membership.allow_flow_builder is not None
                else role_default
            ),
        }
        response_groups.append(GroupWithRoleResponse(**group_dict))

    logger.info(
        f"User {current_user.email} retrieved {len(response_groups)} groups with roles"
    )
    return response_groups


@router.get("/", response_model=List[GroupResponse])
async def list_groups(
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: SystemAdminUserDep,
    group_context: GroupContextDep,
    skip: int = 0,
    limit: int = 100,
) -> List[GroupResponse]:
    """
    List all groups with user counts.

    Admin endpoint for viewing all groups in the system.
    SECURITY: Requires SYSTEM admin — this exposes every tenant's groups, so a
    workspace admin of one group must not be able to enumerate other tenants.
    """
    # Use injected service

    # Get groups with user counts
    groups_with_counts = await service.list_groups(skip=skip, limit=limit)

    # Convert to response objects
    response_groups = []
    for group_data in groups_with_counts:
        response_groups.append(GroupResponse(**group_data))

    return response_groups


@router.post("/", response_model=GroupResponse, status_code=status.HTTP_201_CREATED)
async def create_group(
    group_data: GroupCreateRequest,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> GroupResponse:
    """
    Create a new group manually.

    Admin endpoint for manual group creation with full control.
    Requires admin privileges.
    """
    # Check permissions - only admins can create groups
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can create groups")

    # Use injected service

    # Create group with admin context
    group = await service.create_group(
        name=group_data.name,
        description=group_data.description,
        created_by_email=str(admin_user.email),
    )

    # Get user count (will be 0 for new group)
    user_count = await service.get_group_user_count(group.id)

    # Convert Group object to dict for response
    group_dict = {
        "id": group.id,
        "name": group.name,
        "status": group.status,
        "description": group.description,
        "auto_created": group.auto_created,
        "created_by_email": group.created_by_email,
        "created_at": group.created_at,
        "updated_at": group.updated_at,
        "user_count": user_count,
    }

    logger.info(f"Created group {group.id} by {admin_user.email}")
    return GroupResponse(**group_dict)


@router.get("/stats", response_model=GroupStatsResponse)
async def get_group_stats(
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: SystemAdminUserDep,
    group_context: GroupContextDep,
) -> GroupStatsResponse:
    """
    Get group statistics.

    Declared before ``GET /{group_id}``: FastAPI matches routes in order, and
    the path parameter would otherwise read "stats" as a group id (404).

    Admin endpoint for viewing system-wide group statistics.
    SECURITY: Requires SYSTEM admin — these are cross-tenant aggregates.
    """
    # Use injected service

    stats = await service.get_group_stats()
    return GroupStatsResponse(**stats)


@router.get("/{group_id}", response_model=GroupResponse)
async def get_group(
    group_id: str,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> GroupResponse:
    """Get a specific group by ID. Requires admin privileges on the target group."""
    # SECURITY (audit L1): being an admin of the current workspace does not
    # make you an admin of the group you are reading.
    await _verify_group_admin(service, admin_user, group_id)

    group = await service.get_group_by_id(group_id)
    if not group:
        raise NotFoundError(f"Group {group_id} not found")

    user_count = await service.get_group_user_count(group.id)
    group_dict = {
        "id": group.id,
        "name": group.name,
        "status": group.status,
        "description": group.description,
        "auto_created": group.auto_created,
        "created_by_email": group.created_by_email,
        "created_at": group.created_at,
        "updated_at": group.updated_at,
        "user_count": user_count,
    }

    return GroupResponse(**group_dict)


@router.put("/{group_id}", response_model=GroupResponse)
async def update_group(
    group_id: str,
    group_data: GroupUpdateRequest,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> GroupResponse:
    """Update a group. Requires admin privileges on the target group."""
    # SECURITY: must be a system admin or an admin of THIS group (not just any group)
    await _verify_group_admin(service, admin_user, group_id)

    # Use injected service

    group = await service.update_group(
        group_id=group_id, **group_data.model_dump(exclude_unset=True)
    )

    user_count = await service.get_group_user_count(group.id)
    group_dict = {
        "id": group.id,
        "name": group.name,
        "status": group.status,
        "description": group.description,
        "auto_created": group.auto_created,
        "created_by_email": group.created_by_email,
        "created_at": group.created_at,
        "updated_at": group.updated_at,
        "user_count": user_count,
    }

    logger.info(f"Updated group {group_id} by {admin_user.email}")
    return GroupResponse(**group_dict)


@router.delete("/{group_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_group(
    group_id: str,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> None:
    """
    Delete a group and its user assignments (memberships).

    This action cannot be undone.
    Requires admin privileges on the target group.
    404 when the group does not exist; a failed delete is a 500 whose cause
    stays in the server log.
    """
    # SECURITY: must be a system admin or an admin of THIS group (not just any group)
    await _verify_group_admin(service, admin_user, group_id)

    await service.delete_group(group_id)
    logger.info(f"Deleted group {group_id} by {admin_user.email}")
    # Explicitly return None for 204 response to ensure proper session handling
    return None


@router.get("/{group_id}/users", response_model=List[GroupUserResponse])
async def list_group_users(
    group_id: str,
    service: Annotated[GroupService, Depends(get_group_service)],
    current_user: AuthenticatedUserDep,
    group_context: GroupContextDep,
    skip: int = 0,
    limit: int = 100,
) -> List[GroupUserResponse]:
    """
    List all users in a group.

    Security requirements:
    - System admins can view users in any workspace
    - Regular users must be a workspace admin of the specific group they're querying
    """
    # Use injected service

    # Verify group exists
    group = await service.get_group_by_id(group_id)
    if not group:
        raise NotFoundError(f"Group {group_id} not found")

    # Check if user is a system admin (can view any workspace)
    is_system_admin = getattr(current_user, "is_system_admin", False)

    if not is_system_admin:
        # For non-system admins, check if they're a workspace admin of this specific group
        user_group_membership = await service.get_user_group_membership(
            current_user.id, group_id
        )
        if not user_group_membership:
            raise ForbiddenError(
                "You must be a member of this workspace to view its users"
            )

        # Check if user is a workspace admin of this specific group
        if user_group_membership.role.lower() != "admin":
            raise ForbiddenError("Only workspace admins can view workspace users")

    group_users_with_details = await service.list_group_users(
        group_id=group_id, skip=skip, limit=limit
    )

    # Construct responses
    responses = []
    for group_user_data in group_users_with_details:
        responses.append(GroupUserResponse(**group_user_data))

    return responses


@router.post(
    "/{group_id}/users",
    response_model=GroupUserResponse,
    status_code=status.HTTP_201_CREATED,
)
async def assign_user_to_group(
    group_id: str,
    user_data: GroupUserCreateRequest,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> GroupUserResponse:
    """
    Assign a user to a group manually.

    Admin endpoint for manual user assignment with role control.
    Requires admin privileges on the target group.
    """
    # SECURITY: must be a system admin or an admin of THIS group (not just any group)
    await _verify_group_admin(service, admin_user, group_id)

    # Use injected service

    # Verify group exists
    group = await service.get_group_by_id(group_id)
    if not group:
        raise NotFoundError(f"Group {group_id} not found")

    # Create or update user assignment
    group_user_data = await service.assign_user_to_group(
        group_id=group_id,
        user_email=user_data.user_email,
        role=user_data.role,
        assigned_by_email=admin_user.email,
    )

    logger.info(
        f"Assigned user {user_data.user_email} to group {group_id} by {admin_user.email}"
    )
    return GroupUserResponse(**group_user_data)


@router.put("/{group_id}/users/{user_id}", response_model=GroupUserResponse)
async def update_group_user(
    group_id: str,
    user_id: str,
    user_data: GroupUserUpdateRequest,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> GroupUserResponse:
    """Update a user's role or status in a group. Requires admin privileges on the target group."""
    # SECURITY: must be a system admin or an admin of THIS group (not just any group)
    await _verify_group_admin(service, admin_user, group_id)

    # Use injected service

    group_user = await service.update_group_user(
        group_id=group_id, user_id=user_id, **user_data.model_dump(exclude_unset=True)
    )

    # Get email for response via UserService
    user_svc = UserService(service.session)
    user = await user_svc.get_user(user_id)
    email = user.email if user else f"{user_id}@databricks.com"

    response_data = {
        "id": group_user.id,
        "group_id": group_user.group_id,
        "user_id": group_user.user_id,
        "role": group_user.role,
        "status": group_user.status,
        "joined_at": group_user.joined_at,
        "auto_created": group_user.auto_created,
        "created_at": group_user.created_at,
        "updated_at": group_user.updated_at,
        "email": email,
        "allow_agent_builder": group_user.allow_agent_builder,
        "allow_flow_builder": group_user.allow_flow_builder,
    }

    logger.info(f"Updated user {user_id} in group {group_id} by {admin_user.email}")
    return GroupUserResponse(**response_data)


@router.delete("/{group_id}/users/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
async def remove_user_from_group(
    group_id: str,
    user_id: str,
    service: Annotated[GroupService, Depends(get_group_service)],
    admin_user: AdminUserDep,
    group_context: GroupContextDep,
) -> None:
    """Remove a user from a group. Requires admin privileges on the target group."""
    # SECURITY: must be a system admin or an admin of THIS group (not just any group)
    await _verify_group_admin(service, admin_user, group_id)

    # Use injected service

    await service.remove_user_from_group(group_id=group_id, user_id=user_id)

    logger.info(f"Removed user {user_id} from group {group_id} by {admin_user.email}")
    # Explicitly return None for 204 response to ensure proper session handling
    return None


@router.get("/debug/context", response_model=GroupContextResponse)
async def get_group_context_debug(
    group_context: GroupContextDep,
) -> GroupContextResponse:
    """
    Debug endpoint to show current group context.

    This endpoint helps verify that group isolation is working correctly
    by showing what group context is extracted from the request headers.
    """
    if not settings.DEBUG_MODE:
        raise HTTPException(status_code=404)
    return GroupContextResponse(
        group_id=group_context.primary_group_id,
        group_email=group_context.group_email,
        user_id=group_context.user_id,
        access_token_present=bool(group_context.access_token),
        message=f"Group context extracted successfully for {group_context.group_email or 'anonymous user'}",
    )


# Legacy compatibility removed - migration complete
