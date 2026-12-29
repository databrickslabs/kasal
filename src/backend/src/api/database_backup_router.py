"""Database backups: export to, import from and list a Databricks volume.

Included by ``database_management_router`` under its ``/database-management``
prefix and tags; that module re-exports every name here. Each route is for
system administrators only, because a backup holds every workspace's data.
"""

from typing import Annotated

from fastapi import APIRouter, Depends

from src.core.exceptions import ForbiddenError, KasalError
from src.core.logger import LoggerManager
from src.dependencies.providers import GroupContextDep, SessionDep
from src.schemas.database_management import (
    ExportRequest,
    ExportResponse,
    ImportRequest,
    ImportResponse,
    ListBackupsRequest,
    ListBackupsResponse,
)
from src.services.databricks.lakebase.management import DatabaseManagementService
from src.utils.databricks_app import service_principal_env
from src.utils.user_context import GroupContext, UserContext

router = APIRouter()
logger = LoggerManager.get_instance().api


def get_database_management_service(
    session: SessionDep, group_context: GroupContextDep
) -> DatabaseManagementService:
    """
    Dependency factory for DatabaseManagementService.
    Extracts user token from GroupContext for OBO authentication.
    """
    # Use token from GroupContext which properly extracts X-Forwarded-Access-Token
    user_token = group_context.access_token if group_context else None
    # Service will create its own repository internally
    return DatabaseManagementService(session=session, user_token=user_token)


DatabaseManagementServiceDep = Annotated[
    DatabaseManagementService, Depends(get_database_management_service)
]


def _is_system_admin(group_context: GroupContext) -> bool:
    """Whether the caller is a SYSTEM administrator (a workspace admin is not)."""
    return bool(
        hasattr(group_context, "current_user")
        and group_context.current_user
        and getattr(group_context.current_user, "is_system_admin", False)
    )


def _scope_auth_to(group_context: GroupContext, operation: str) -> None:
    """Set UserContext so the auth chain's PAT lookup can find the group_id."""
    UserContext.set_group_context(group_context)
    logger.info(
        "[%s] Set UserContext with group_id: %s",
        operation,
        group_context.primary_group_id if group_context else None,
    )


@router.post("/export", response_model=ExportResponse)
async def export_database(
    request: ExportRequest,
    service: DatabaseManagementServiceDep,
    group_context: GroupContextDep,
) -> ExportResponse:
    """
    Export database to a Databricks volume.
    SECURITY: Only system admins can export the entire database.

    Args:
        request: Export request with catalog, schema, and volume name
        service: Database management service (injected)
        group_context: Group context for permissions

    Returns:
        Export result with Databricks URL for the backup
    """
    # SECURITY: Workspace admins should NOT be able to export all tenants' data
    if not _is_system_admin(group_context):
        raise ForbiddenError(
            "Only system administrators can export the database. This operation exports data from all workspaces."
        )

    _scope_auth_to(group_context, "EXPORT")
    logger.info(
        "[EXPORT DEBUG] Database export request - catalog: %s, schema: %s, volume: %s",
        request.catalog,
        request.schema_name,
        request.volume_name,
    )
    logger.info(
        "[EXPORT DEBUG] User token available: %s, SPN configured: %s",
        bool(service.user_token),
        bool(service_principal_env()[0]),
    )

    if not service.user_token:
        logger.warning(
            "[EXPORT DEBUG] No user token available - will use fallback authentication"
        )

    result = await service.export_to_volume(
        catalog=request.catalog,
        schema=request.schema_name,
        volume_name=request.volume_name,
        export_format=request.export_format,
    )

    if not result["success"]:
        raise KasalError(result.get("error", "Export failed"))

    return ExportResponse(**result)


@router.post("/import", response_model=ImportResponse)
async def import_database(
    request: ImportRequest,
    service: DatabaseManagementServiceDep,
    group_context: GroupContextDep,
) -> ImportResponse:
    """
    Import database from a Databricks volume.
    SECURITY: Only system admins can import and overwrite the entire database.

    Args:
        request: Import request with catalog, schema, volume name, and backup filename
        service: Database management service (injected)
        group_context: Group context for permissions

    Returns:
        Import result with database statistics
    """
    # SECURITY: Workspace admins should NOT be able to overwrite all tenants' data
    if not _is_system_admin(group_context):
        raise ForbiddenError(
            "Only system administrators can import database backups. This operation replaces data from all workspaces."
        )

    _scope_auth_to(group_context, "IMPORT")

    result = await service.import_from_volume(
        catalog=request.catalog,
        schema=request.schema_name,
        volume_name=request.volume_name,
        backup_filename=request.backup_filename,
    )

    if not result["success"]:
        raise KasalError(result.get("error", "Import failed"))

    return ImportResponse(**result)


@router.post("/list-backups", response_model=ListBackupsResponse)
async def list_backups(
    request: ListBackupsRequest,
    service: DatabaseManagementServiceDep,
    group_context: GroupContextDep,
) -> ListBackupsResponse:
    """
    List all database backups in a Databricks volume.
    SECURITY: Only system admins can list database backups.

    Args:
        request: Request with catalog, schema, and volume name
        service: Database management service (injected)
        group_context: Group context for permissions

    Returns:
        List of available backups with their Databricks URLs
    """
    if not _is_system_admin(group_context):
        raise ForbiddenError("Only system administrators can list database backups.")

    result = await service.list_backups(
        catalog=request.catalog,
        schema=request.schema_name,
        volume_name=request.volume_name,
    )

    if not result["success"]:
        raise KasalError(result.get("error", "Failed to list backups"))

    return ListBackupsResponse(**result)
