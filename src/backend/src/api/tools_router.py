"""
API router for tool operations.

This module provides endpoints for managing and interacting with tools.
"""

import logging
from typing import Annotated, Any, Dict, List

from fastapi import APIRouter, Depends, status

from src.core.exceptions import (
    BadRequestError,
    ForbiddenError,
)
from src.dependencies.providers import (
    GroupContextDep,
    SessionDep,
    ToolSecretsVisibleDep,
)
from src.schemas.tool import (
    ToggleResponse,
    ToolCreate,
    ToolListResponse,
    ToolResponse,
    ToolUpdate,
    masked_config,
    masked_tool,
)
from src.services.tools.tool_service import ToolService
from src.utils.permissions import check_role_in_context, is_system_admin, require_admin

# Create router instance
router = APIRouter(
    prefix="/tools",
    tags=["tools"],
    responses={404: {"description": "Not found"}},
)

# Set up logger
logger = logging.getLogger(__name__)


async def get_tool_service(session: SessionDep) -> ToolService:
    """
    Dependency provider for ToolService.

    Creates service with session following the pattern:
    Router → Service → Repository → DB

    Args:
        session: Database session from FastAPI DI

    Returns:
        ToolService instance with session
    """
    return ToolService(session)


# Type alias for cleaner function signatures
ToolServiceDep = Annotated[ToolService, Depends(get_tool_service)]


@router.get("", response_model=List[ToolResponse])
async def get_tools(
    service: ToolServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> List[ToolResponse]:
    """
    Get all tools for the current group.

    Any member. Stored credentials in ``config`` are masked for members
    without builder rights.

    Args:
        service: Injected ToolService instance
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials

    Returns:
        List of tools for the current group
    """
    tools = await service.get_all_tools_for_group(group_context)
    if secrets_visible:
        return tools.tools
    return [masked_tool(tool) for tool in tools.tools]


@router.get("/enabled", response_model=ToolListResponse)
async def get_enabled_tools(
    service: ToolServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> ToolListResponse:
    """
    Get all enabled tools for the current group.

    Any member. Stored credentials in ``config`` are masked for members
    without builder rights.

    Args:
        service: Injected ToolService instance
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials
    """
    logger.info("Getting enabled tools")
    tools_response = await service.get_enabled_tools_for_group(group_context)
    logger.info(f"Found {tools_response.count} enabled tools")
    if secrets_visible:
        return tools_response
    masked = [masked_tool(tool) for tool in tools_response.tools]
    return ToolListResponse(tools=masked, count=len(masked))


@router.get("/global", response_model=ToolListResponse)
@require_admin()
async def list_global_tools(
    service: ToolServiceDep,
    group_context: GroupContextDep,
) -> ToolListResponse:
    """List globally cataloged tools (base tools with no group_id)."""
    from src.services.tools.tool_service import _filter_personal_workspace_tools

    all_tools = await service.get_all_tools()
    base_tools = [t for t in all_tools.tools if getattr(t, "group_id", None) is None]
    # Hide personal-workspace-only tools (Gmail) outside the personal workspace.
    base_tools = _filter_personal_workspace_tools(base_tools, group_context)
    return ToolListResponse(tools=base_tools, count=len(base_tools))


@router.get("/{tool_id}", response_model=ToolResponse)
async def get_tool_by_id(
    tool_id: int,
    service: ToolServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> ToolResponse:
    """
    Get a tool by ID with group isolation.

    Any member. Stored credentials in ``config`` are masked for members
    without builder rights.

    Args:
        tool_id: ID of the tool to get
        service: Injected ToolService instance
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials
    """
    logger.info(f"Getting tool with ID {tool_id}")
    tool = await service.get_tool_with_group_check(tool_id, group_context)
    logger.info(f"Found tool with ID {tool_id}")
    return tool if secrets_visible else masked_tool(tool)


@router.post("/", response_model=ToolResponse, status_code=status.HTTP_201_CREATED)
async def create_tool(
    tool_data: ToolCreate,
    service: ToolServiceDep,
    group_context: GroupContextDep,
) -> ToolResponse:
    """
    Create a new tool with group isolation.
    Only Editors and Admins can create tools.

    Uses dependency injection to get ToolService with repository.

    Args:
        tool_data: Tool data for creation
        service: Injected ToolService instance
        group_context: Group context from headers
    """
    # Check permissions - only editors and admins can create tools
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can create tools")

    logger.info(f"Creating tool with title '{tool_data.title}'")
    tool = await service.create_tool_with_group(tool_data, group_context)
    logger.info(f"Created tool with ID {tool.id}")
    return tool


@router.put("/{tool_id}", response_model=ToolResponse)
async def update_tool(
    tool_id: int,
    tool_data: ToolUpdate,
    service: ToolServiceDep,
    group_context: GroupContextDep,
) -> ToolResponse:
    """
    Update an existing tool with group isolation.
    Only Editors and Admins can update tools; a global tool (no group) only
    a system admin (enforced in ToolService, so every caller gets it).

    Uses dependency injection to get ToolService with repository.

    Args:
        tool_id: ID of the tool to update
        tool_data: Tool data for update
        service: Injected ToolService instance
        group_context: Group context from headers
    """
    # Check permissions - only editors and admins can update tools
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can update tools")

    logger.info(f"Updating tool with ID {tool_id}")
    tool = await service.update_tool_with_group_check(tool_id, tool_data, group_context)
    logger.info(f"Updated tool with ID {tool_id}")
    return tool


@router.delete("/{tool_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_tool(
    tool_id: int,
    session: SessionDep,
    group_context: GroupContextDep,
) -> None:
    """
    Delete a tool with group isolation.
    Only Editors and Admins can delete tools; a global tool (no group) only
    a system admin (enforced in ToolService).

    Args:
        tool_id: ID of the tool to delete
        db: Database session
        group_context: Group context from headers
    """
    # Check permissions - only editors and admins can delete tools
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can delete tools")

    logger.info(f"Deleting tool with ID {tool_id}")
    service = ToolService(session)
    await service.delete_tool_with_group_check(tool_id, group_context)
    logger.info(f"Deleted tool with ID {tool_id}")


@router.patch("/{tool_id}/toggle-enabled", response_model=ToggleResponse)
async def toggle_tool_enabled(
    tool_id: int,
    session: SessionDep,
    group_context: GroupContextDep,
) -> ToggleResponse:
    """
    Toggle the enabled status of a tool with group isolation.

    Args:
        tool_id: ID of the tool to toggle
        db: Database session
        group_context: Group context from headers
    """
    # SECURITY: enabling a tool (incl. powerful/credentialed ones) is a
    # privileged change — restrict to editors/admins, like create/update/delete.
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can enable or disable tools")

    logger.info(f"Toggling enabled status for tool with ID {tool_id}")
    service = ToolService(session)
    response = await service.toggle_tool_enabled_with_group_check(
        tool_id, group_context
    )
    status_text = "enabled" if response.enabled else "disabled"
    logger.info(f"Tool with ID {tool_id} {status_text}")
    return response


# Removed enable-all and disable-all endpoints for security reasons
# Individual tool enabling now requires security disclaimer confirmation


@router.get("/configurations/all", response_model=Dict[str, Dict[str, Any]])
async def get_all_tool_configurations(
    service: ToolServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> Dict[str, Dict[str, Any]]:
    """
    Get configurations for all tools for the current group using group-first override.

    Any member; stored credentials are masked for members without builder rights.
    """
    logger.info("Getting all tool configurations (group-aware)")
    configs = await service.get_all_tool_configurations_for_group(group_context)
    logger.info(f"Retrieved configurations for {len(configs)} tools")
    if secrets_visible:
        return configs
    return {title: masked_config(config) for title, config in configs.items()}


@router.get("/configurations/{tool_name}", response_model=Dict[str, Any])
async def get_tool_configuration(
    tool_name: str,
    service: ToolServiceDep,
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> Dict[str, Any]:
    """
    Get configuration for a specific tool with group-first fallback to base.

    Any member; stored credentials are masked for members without builder rights.
    """
    logger.info(f"Getting configuration for tool: {tool_name}")
    config = await service.get_tool_configuration_with_group_check(
        tool_name, group_context
    )
    return config if secrets_visible else masked_config(config)


@router.put("/configurations/{tool_name}", response_model=Dict[str, Any])
async def update_tool_configuration(
    tool_name: str,
    config: Dict[str, Any],
    service: ToolServiceDep,
    group_context: GroupContextDep,
) -> Dict[str, Any]:
    """
    Update configuration for a specific tool, scoped to the caller's group.
    Only Admins can configure tools.
    """
    # Enforce admin-only configuration changes
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can configure tools")

    logger.info(f"Updating configuration for tool: {tool_name}")
    updated = await service.update_tool_configuration_group_scoped(
        tool_name, config, group_context
    )
    return updated.config or {}


@router.patch("/{tool_id}/global-availability", response_model=ToolResponse)
async def set_global_availability(
    tool_id: int,
    payload: Dict[str, Any],
    service: ToolServiceDep,
    group_context: GroupContextDep,
) -> ToolResponse:
    """System admin: set global availability (enabled) for a base tool.

    Rejects if the tool is group-scoped (must be a base tool with group_id=None).
    """
    # System admins only: a base tool is every workspace's tool.
    if not is_system_admin(group_context):
        raise ForbiddenError("Only system admins can change global tool availability")
    if "enabled" not in payload or not isinstance(payload["enabled"], bool):
        raise BadRequestError("'enabled' boolean is required")

    return await service.set_global_availability(
        tool_id, payload["enabled"], group_context
    )
