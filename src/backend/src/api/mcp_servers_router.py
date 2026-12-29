"""The MCP server registry: list, read, create, update, delete and toggle the MCP
servers a workspace may use, their global/workspace availability, and the global
MCP settings.

Mounted under ``/mcp`` by ``mcp_router``, which also holds the Databricks MCP
catalog (``/mcp/databricks/*``) and the connection test.
"""

import logging
from typing import Annotated, Optional

from fastapi import APIRouter, Depends, status

from src.core.exceptions import BadRequestError, ForbiddenError
from src.dependencies.providers import GroupContextDep, SessionDep
from src.schemas.mcp import (
    MCPServerCreate,
    MCPServerListResponse,
    MCPServerResponse,
    MCPServerUpdate,
    MCPSettingsResponse,
    MCPSettingsUpdate,
    MCPToggleResponse,
)
from src.services.mcp.mcp_client.service import MCPService
from src.utils.permissions import check_role_in_context, is_system_admin
from src.utils.user_context import GroupContext

# No prefix or tags of its own: mcp_router mounts it under /mcp with its tags.
router = APIRouter()

logger = logging.getLogger(__name__)


async def get_mcp_service(session: SessionDep) -> MCPService:
    """
    Dependency provider for MCPService.

    Creates service with properly injected session following the pattern:
    Router → Service → Repository → DB

    Args:
        session: Database session from FastAPI DI

    Returns:
        MCPService instance with injected session
    """
    return MCPService(session=session)


# Type alias for cleaner function signatures
MCPServiceDep = Annotated[MCPService, Depends(get_mcp_service)]


def _is_global_admin(group_context: Optional[GroupContext]) -> bool:
    """
    Whether the caller may manage GLOBAL (base) MCP servers: system admins only.

    A base row is every workspace's server, so changing one is a
    system-administration action. This gate used to accept an effective
    workspace-admin role as well, which let a workspace admin change and
    delete servers shared by every other workspace (audit F03).
    """
    return is_system_admin(group_context) if group_context is not None else False


def _require_enabled_flag(payload: dict[str, object]) -> bool:
    """Validate and extract a boolean ``enabled`` from a PATCH body."""
    if "enabled" not in payload or not isinstance(payload["enabled"], bool):
        raise BadRequestError("'enabled' boolean is required")
    return bool(payload["enabled"])


@router.get("/servers", response_model=MCPServerListResponse)
async def get_mcp_servers(
    service: MCPServiceDep, group_context: GroupContextDep
) -> MCPServerListResponse:
    """
    Get MCP servers effective for the current workspace (group).
    Deduplicated by name, preferring workspace overrides over base.

    Only workspace admins see the full list (including disabled servers, which
    they manage in Configuration → MCP). Everyone else sees only the servers an
    admin has ENABLED — the curated allow-list — so regular users can't pick
    servers the workspace hasn't sanctioned.
    """
    group_id = (
        getattr(group_context, "primary_group_id", None) if group_context else None
    )
    is_admin = check_role_in_context(group_context, ["admin"])
    return await service.get_all_servers_effective(group_id, enabled_only=not is_admin)


@router.get("/servers/enabled", response_model=MCPServerListResponse)
async def get_enabled_mcp_servers(
    service: MCPServiceDep, group_context: GroupContextDep
) -> MCPServerListResponse:
    """
    Get the enabled MCP servers of the caller's groups, plus the base servers.
    """
    logger.info("Getting enabled MCP servers")
    servers_response = await service.get_enabled_servers(
        getattr(group_context, "group_ids", None) or []
    )
    logger.info("Found %s enabled MCP servers", servers_response.count)
    return servers_response


@router.get("/servers/global", response_model=MCPServerListResponse)
async def get_global_mcp_servers(
    service: MCPServiceDep, group_context: GroupContextDep
) -> MCPServerListResponse:
    """
    Get the globally enabled MCP servers of the caller's groups, plus the base
    servers.
    """
    logger.info("Getting globally enabled MCP servers")
    servers_response = await service.get_global_servers(
        getattr(group_context, "group_ids", None) or []
    )
    logger.info("Found %s globally enabled MCP servers", servers_response.count)
    return servers_response


@router.get("/servers/base", response_model=MCPServerListResponse)
async def get_base_mcp_servers(
    service: MCPServiceDep, group_context: GroupContextDep
) -> MCPServerListResponse:
    """
    Get the base/global MCP servers (group_id IS NULL) — the system-admin
    catalog. A base server is "available to all workspaces" when enabled.
    Only system admins manage this list.
    """
    if not _is_global_admin(group_context):
        raise ForbiddenError("Only system admins can view global MCP servers")
    return await service.get_base_servers()


@router.post(
    "/servers/global",
    response_model=MCPServerResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_global_mcp_server(
    server_data: MCPServerCreate,
    service: MCPServiceDep,
    group_context: GroupContextDep,
) -> MCPServerResponse:
    """
    Create a base/global MCP server (group_id IS NULL), available to all
    workspaces. Only system admins can create global MCP servers.
    """
    if not _is_global_admin(group_context):
        raise ForbiddenError("Only system admins can create global MCP servers")
    logger.info("Creating global MCP server with name '%s'", server_data.name)
    server = await service.create_global_server(server_data)
    logger.info("Created global MCP server with ID %s", server.id)
    return server


@router.get("/servers/{server_id}", response_model=MCPServerResponse)
async def get_mcp_server(
    server_id: int, service: MCPServiceDep, group_context: GroupContextDep
) -> MCPServerResponse:
    """
    Get an MCP server by ID.
    """
    logger.info("Getting MCP server with ID %s", server_id)
    server = await service.get_server_by_id(server_id, group_context)
    logger.info("Found MCP server with ID %s", server_id)
    return server


@router.post(
    "/servers", response_model=MCPServerResponse, status_code=status.HTTP_201_CREATED
)
async def create_mcp_server(
    server_data: MCPServerCreate,
    service: MCPServiceDep,
    group_context: GroupContextDep,
) -> MCPServerResponse:
    """
    Create a new MCP server.
    Only Admins can create MCP servers.

    Behavior:
    - If a workspace context (group_id) is present, the server is created scoped to that workspace
      to prevent cross-workspace visibility.
    - Otherwise, it is created as a base (global) server.
    """
    # Check permissions - only admins can create MCP servers
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can create MCP servers")

    # Determine workspace scoping
    group_id = (
        getattr(group_context, "primary_group_id", None) if group_context else None
    )

    logger.info(
        "Creating MCP server with name '%s' scoped to group_id=%s",
        server_data.name,
        group_id,
    )
    server = await service.create_server(server_data, group_id=group_id)
    logger.info("Created MCP server with ID %s", server.id)
    return server


@router.put("/servers/{server_id}", response_model=MCPServerResponse)
async def update_mcp_server(
    server_id: int,
    server_data: MCPServerUpdate,
    service: MCPServiceDep,
    group_context: GroupContextDep,
) -> MCPServerResponse:
    """
    Update an existing MCP server.
    Only Admins can update MCP servers.
    """
    # Check permissions - workspace admins (own rows) or system admins (base rows)
    if not (
        check_role_in_context(group_context, ["admin"])
        or _is_global_admin(group_context)
    ):
        raise ForbiddenError("Only admins can update MCP servers")

    logger.info("Updating MCP server with ID %s", server_id)
    server = await service.update_server(server_id, server_data, group_context)
    logger.info("Updated MCP server with ID %s", server_id)
    return server


@router.delete("/servers/{server_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_mcp_server(
    server_id: int, service: MCPServiceDep, group_context: GroupContextDep
) -> None:
    """
    Delete an MCP server.
    Only Admins can delete MCP servers.
    """
    # Check permissions - workspace admins (own rows) or system admins (base rows)
    if not (
        check_role_in_context(group_context, ["admin"])
        or _is_global_admin(group_context)
    ):
        raise ForbiddenError("Only admins can delete MCP servers")

    logger.info("Deleting MCP server with ID %s", server_id)
    await service.delete_server(server_id, group_context)
    logger.info("Deleted MCP server with ID %s", server_id)


@router.patch("/servers/{server_id}/toggle-enabled", response_model=MCPToggleResponse)
async def toggle_mcp_server_enabled(
    server_id: int, service: MCPServiceDep, group_context: GroupContextDep
) -> MCPToggleResponse:
    """
    Toggle the enabled status of an MCP server.
    Only Admins can toggle MCP server status.
    """
    # Check permissions - only admins can toggle MCP servers
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can toggle MCP server status")

    logger.info("Toggling enabled status for MCP server with ID %s", server_id)
    response = await service.toggle_server_enabled(server_id, group_context)
    status_text = "enabled" if response.enabled else "disabled"
    logger.info("MCP server with ID %s %s", server_id, status_text)
    return response


@router.patch(
    "/servers/{server_id}/toggle-global-enabled", response_model=MCPToggleResponse
)
async def toggle_mcp_server_global_enabled(
    server_id: int, service: MCPServiceDep, group_context: GroupContextDep
) -> MCPToggleResponse:
    """
    Toggle the global enabled status of an MCP server.
    Only Admins can toggle global MCP server status.
    """
    # Check permissions - only admins can toggle global MCP server status
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can toggle global MCP server status")

    logger.info("Toggling global enabled status for MCP server with ID %s", server_id)
    response = await service.toggle_server_global_enabled(server_id, group_context)
    status_text = "globally enabled" if response.enabled else "globally disabled"
    logger.info("MCP server with ID %s %s", server_id, status_text)
    return response


@router.post(
    "/servers/{server_id}/enable-for-workspace", response_model=MCPServerResponse
)
async def enable_mcp_server_for_workspace(
    server_id: int, service: MCPServiceDep, group_context: GroupContextDep
) -> MCPServerResponse:
    """
    Create or update a workspace-scoped override for this server and enable it.
    Only Admins can perform this action.
    """
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can enable MCP server for a workspace")
    group_id = getattr(group_context, "primary_group_id", None)
    if not group_id:
        raise BadRequestError("No workspace/group selected")
    return await service.enable_server_for_group(server_id, group_id)


@router.patch(
    "/servers/{server_id}/global-availability", response_model=MCPServerResponse
)
async def set_mcp_server_global_availability(
    server_id: int,
    payload: dict[str, object],
    service: MCPServiceDep,
    group_context: GroupContextDep,
) -> MCPServerResponse:
    """
    System admin: set whether a base/global MCP server is available to all
    workspaces (its ``enabled`` flag). Mirrors Tools' global-availability toggle.
    """
    if not _is_global_admin(group_context):
        raise ForbiddenError("Only system admins can change global MCP availability")
    enabled = _require_enabled_flag(payload)
    logger.info(
        "Setting global availability for MCP server %s to %s", server_id, enabled
    )
    return await service.set_global_availability(server_id, enabled, group_context)


@router.patch(
    "/servers/{server_id}/workspace-enabled", response_model=MCPServerResponse
)
async def set_mcp_server_workspace_enabled(
    server_id: int,
    payload: dict[str, object],
    service: MCPServiceDep,
    group_context: GroupContextDep,
) -> MCPServerResponse:
    """
    Workspace admin: enable/disable a server FOR THIS WORKSPACE only.

    Disabling a globally-available (base) server creates a workspace-scoped
    override (enabled=false) that hides it from this workspace's users without
    affecting other workspaces. Toggling the workspace's own row flips it in place.
    """
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can change MCP server state for a workspace")
    group_id = getattr(group_context, "primary_group_id", None)
    if not group_id:
        raise BadRequestError("No workspace/group selected")
    enabled = _require_enabled_flag(payload)
    logger.info(
        "Setting workspace-enabled for MCP server %s to %s (group=%s)",
        server_id,
        enabled,
        group_id,
    )
    return await service.set_server_enabled_for_group(server_id, group_id, enabled)


@router.get("/settings", response_model=MCPSettingsResponse)
async def get_mcp_settings(
    service: MCPServiceDep, group_context: GroupContextDep
) -> MCPSettingsResponse:
    """
    Get global MCP settings.
    """
    logger.info("Getting global MCP settings")
    settings = await service.get_settings()
    logger.info("Retrieved global MCP settings (enabled: %s)", settings.global_enabled)
    return settings


@router.put("/settings", response_model=MCPSettingsResponse)
async def update_mcp_settings(
    settings_data: MCPSettingsUpdate,
    service: MCPServiceDep,
    group_context: GroupContextDep,
) -> MCPSettingsResponse:
    """
    Update global MCP settings.
    Only Admins can update global MCP settings.
    """
    # Check permissions - only admins can update global MCP settings
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can update global MCP settings")

    logger.info(
        "Updating global MCP settings (enabled: %s)", settings_data.global_enabled
    )
    settings = await service.update_settings(settings_data)
    logger.info("Updated global MCP settings (enabled: %s)", settings.global_enabled)
    return settings
