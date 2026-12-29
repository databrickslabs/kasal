"""
Database Management Service for export/import operations with Databricks volumes.
"""

import asyncio
import os
from datetime import datetime
from typing import Any, Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.config.settings import settings
from src.core.exceptions import BadRequestError
from src.core.logger import LoggerManager
from src.repositories.database_backup_repository import DatabaseBackupRepository
from src.services.databricks.lakebase.backup_files import (
    VolumeLocation,
    backup_type,
    is_unsafe_backup_filename,
    postgres_backup_file,
    restore_mismatch,
    sqlite_backup_filename,
)
from src.services.databricks.lakebase.database_info import (
    LAKEBASE_CONNECTION_FAILED,
    LakebaseStatus,
    info_summary,
    lakebase_status,
)
from src.services.databricks.lakebase.housekeeping import purge_older_than

# DatabricksRoleService import removed - no longer checking Can Manage permission
# Future: Will implement admin group check
# Session is now injected via dependency injection, not created here

logger = LoggerManager.get_instance().system


_SCHEMA_NOT_COVERED = (
    "{action} is not available for this database: in-app backup and restore "
    "only cover PostgreSQL tables in schema 'public', and this database keeps "
    "them in '{schema}' (Lakebase does). Protect a Lakebase database with "
    "Lakebase point-in-time restore or a branch instead."
)

_BYTES_PER_MB = 1024 * 1024

#: Shown in volume links when no workspace URL can be resolved.
_PLACEHOLDER_WORKSPACE_URL = "https://your-workspace.databricks.com"


def _unsupported(db_type: str) -> dict[str, object]:
    return {"success": False, "error": f"Unsupported database type: {db_type}"}


def _isoformat(value: object) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


async def _lakebase_status() -> LakebaseStatus:
    """The stored Lakebase configuration, read through database_router (which
    handles the fallback DB) to avoid a circular dependency."""
    try:
        from src.db.database_router import get_lakebase_config_from_db

        return lakebase_status(await get_lakebase_config_from_db() or {})
    except Exception as e:
        logger.warning(f"Could not check Lakebase status: {e}")
        return LakebaseStatus()


async def _sqlite_db_path() -> str:
    """The SQLite file from settings (default ./app.db), made absolute off the loop."""
    return await asyncio.to_thread(
        os.path.abspath, settings.SQLITE_DB_PATH or "./app.db"
    )


async def _workspace_url() -> str:
    """The workspace URL for volume links (unified auth), else a placeholder."""
    workspace_url = ""
    try:
        from src.utils.databricks_auth import get_auth_context

        auth = await get_auth_context()
        if auth and auth.workspace_url:
            workspace_url = auth.workspace_url.rstrip("/")
    except Exception as exc:
        logger.debug("Workspace URL unavailable for volume link: %s", exc)
    return workspace_url or _PLACEHOLDER_WORKSPACE_URL


async def _dispose_sqlite_pool() -> None:
    """Dispose the engine pool so later requests connect to the restored file.

    DO NOT close the session instead: SQLite would write its cleanup through the
    old file descriptor of the replaced database file and corrupt it. FastAPI's
    context manager closes the session after the response is sent.
    """
    try:
        from src.db.session import engine

        await engine.dispose()
        logger.info(
            "Database connection pool disposed - next requests will connect to new database file"
        )
    except Exception as dispose_error:
        # Continue anyway - import was successful
        logger.warning(f"Failed to dispose connection pool: {dispose_error}")


class DatabaseManagementService:
    """Service for managing database export and import operations with Databricks volumes."""

    def __init__(
        self,
        session: AsyncSession,
        repository: Optional[DatabaseBackupRepository] = None,
        user_token: Optional[str] = None,
    ):
        """
        Initialize the service with a session and repository.

        Args:
            session: Database session from dependency injection
            repository: Database backup repository instance
            user_token: Optional user token for OBO authentication (used in Databricks Apps)
        """
        # Store the injected session
        self.session = session

        # Authentication strategy: Always use OBO when user token is available
        # Falls back to Service Principal or PAT if no user token provided
        logger.info(f"Database Management: User token provided: {bool(user_token)}")
        if user_token:
            logger.info("Database Management: Using OBO authentication with user token")
        else:
            logger.info(
                "Database Management: No user token - will use Service Principal or PAT fallback"
            )

        self.repository = repository or DatabaseBackupRepository(
            session=session, user_token=user_token
        )
        self.user_token = user_token

    async def _backup_database_type(self, session: AsyncSession, action: str) -> str:
        """'sqlite' or 'postgres': the database ``action`` will act on.

        Decided by the session in use, never by settings: inside Databricks Apps
        the settings name the boot SQLite file while requests run on Lakebase.
        Raises BadRequestError where in-app backup cannot cover the data, rather
        than backing up or restoring a database the app does not use.
        """
        db_type = DatabaseBackupRepository.get_database_type(session)
        if db_type == "unknown":
            dialect = DatabaseBackupRepository.dialect_name(session) or "unknown"
            raise BadRequestError(
                f"{action} is not supported for this database ({dialect}); "
                "in-app backup and restore support SQLite and PostgreSQL."
            )
        if db_type == "postgres":
            schema = await self.repository.get_current_schema(session)
            if schema != "public":
                raise BadRequestError(
                    _SCHEMA_NOT_COVERED.format(action=action, schema=schema)
                )
        return db_type

    async def export_to_volume(
        self,
        catalog: str,
        schema: str,
        volume_name: str = "kasal_backups",
        export_format: str = "native",
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Export database to a Databricks volume.

        Args:
            catalog: Databricks catalog name
            schema: Databricks schema name
            volume_name: Volume name (default: kasal_backups)
            session: Optional database session (for PostgreSQL)

        Returns:
            Export result with volume path and Databricks URL
        """
        db_session = session if session else self.session
        db_type = await self._backup_database_type(db_session, "Export")
        location = VolumeLocation(catalog, schema, volume_name)
        try:
            # Backup filename with timestamp and the appropriate extension
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            if db_type == "sqlite":
                return await self._export_sqlite(location, timestamp)
            if db_type == "postgres":
                return await self._export_postgres(
                    location, timestamp, export_format, db_session
                )
            return _unsupported(db_type)
        except Exception as e:
            logger.error(f"Error exporting database to volume: {e}")
            return {"success": False, "error": str(e)}

    async def _export_sqlite(
        self, location: VolumeLocation, timestamp: str
    ) -> dict[str, object]:
        """Upload the SQLite file itself; native format is always .db."""
        db_path = await _sqlite_db_path()
        if not await asyncio.to_thread(os.path.exists, db_path):
            return {
                "success": False,
                "error": f"Database file not found at {db_path}",
            }

        # Database size before export
        size_bytes = await asyncio.to_thread(os.path.getsize, db_path)
        backup_filename = sqlite_backup_filename(timestamp)
        backup_result = await self.repository.create_sqlite_backup(
            source_path=db_path,
            catalog=location.catalog,
            schema=location.schema,
            volume_name=location.volume_name,
            backup_filename=backup_filename,
        )
        if not backup_result["success"]:
            return backup_result

        result = await self._export_summary(
            location,
            backup_result["backup_path"],
            backup_filename,
            backup_result["backup_size"],
            "sqlite",
        )
        result["original_size_mb"] = round(size_bytes / _BYTES_PER_MB, 2)
        return result

    async def _export_postgres(
        self,
        location: VolumeLocation,
        timestamp: str,
        export_format: str,
        db_session: AsyncSession,
    ) -> dict[str, object]:
        """Dump PostgreSQL as SQL (default) or as a SQLite file; no original
        file size to report."""
        backup_filename, postgres_export_format = postgres_backup_file(
            export_format, timestamp
        )
        backup_result = await self.repository.create_postgres_backup(
            catalog=location.catalog,
            schema=location.schema,
            volume_name=location.volume_name,
            backup_filename=backup_filename,
            export_format=postgres_export_format,
            session=db_session,
        )
        if not backup_result["success"]:
            return backup_result

        return await self._export_summary(
            location,
            backup_result["backup_path"],
            backup_filename,
            backup_result["backup_size"],
            "postgres",
        )

    async def _export_summary(
        self,
        location: VolumeLocation,
        backup_path: str,
        backup_filename: str,
        backup_size: float,
        db_type: str,
    ) -> dict[str, object]:
        """Rotate old backups and describe the new one, with volume links."""
        backup_size_mb = backup_size / _BYTES_PER_MB

        # The main volume browse URL (the only one that works properly)
        volume_browse_url = location.browse_url(await _workspace_url())
        export_files = await self._rotate_and_list(location)

        logger.info(
            f"Database exported successfully to {backup_path} ({backup_size_mb:.2f} MB)"
        )
        return {
            "success": True,
            "backup_path": backup_path,
            "backup_filename": backup_filename,
            "volume_path": location.dotted,
            "volume_browse_url": volume_browse_url,
            "databricks_url": volume_browse_url,  # Keep both for backward compatibility
            "export_files": export_files,
            "size_mb": round(backup_size_mb, 2),
            "timestamp": datetime.now().isoformat(),
            "catalog": location.catalog,
            "schema": location.schema,
            "volume": location.volume_name,
            "database_type": db_type,
        }

    async def _rotate_and_list(
        self, location: VolumeLocation
    ) -> list[dict[str, object]]:
        """Keep the newest five backups, then list what is left."""
        cleanup_result = await self.repository.cleanup_old_backups(
            catalog=location.catalog,
            schema=location.schema,
            volume_name=location.volume_name,
            keep_count=5,
        )
        if cleanup_result["success"] and cleanup_result.get("deleted"):
            logger.info(f"Cleaned up old backups: {cleanup_result['deleted']}")

        backups_list = await self.repository.list_backups(
            catalog=location.catalog,
            schema=location.schema,
            volume_name=location.volume_name,
        )
        # list_backups returns a list, not a dict
        return [
            {
                "filename": backup["filename"],
                "size_mb": backup.get("size", 0) / _BYTES_PER_MB,
                "created_at": _isoformat(backup["created_at"]),
            }
            for backup in backups_list or []
        ]

    async def import_from_volume(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        backup_filename: str,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Import database from a Databricks volume.

        Args:
            catalog: Databricks catalog name
            schema: Databricks schema name
            volume_name: Volume name
            backup_filename: Name of the backup file to import
            session: Optional database session (for PostgreSQL)

        Returns:
            Import result
        """
        # Validate filename to prevent path traversal
        if is_unsafe_backup_filename(backup_filename):
            return {"success": False, "error": "Invalid backup filename"}
        db_session = session if session else self.session
        db_type = await self._backup_database_type(db_session, "Import")
        try:
            return await self._restore_from_volume(
                VolumeLocation(catalog, schema, volume_name),
                backup_filename,
                db_type,
                db_session,
            )
        except Exception as e:
            logger.error(f"Error importing database from volume: {e}")
            return {"success": False, "error": str(e)}

    async def _restore_from_volume(
        self,
        location: VolumeLocation,
        backup_filename: str,
        db_type: str,
        db_session: AsyncSession,
    ) -> dict[str, object]:
        """Restore ``backup_filename`` into the database of type ``db_type``."""
        mismatch = restore_mismatch(db_type, backup_type(backup_filename))
        if mismatch:
            return {"success": False, "error": mismatch}

        if db_type == "sqlite":
            restore_result = await self.repository.restore_sqlite_backup(
                catalog=location.catalog,
                schema=location.schema,
                volume_name=location.volume_name,
                backup_filename=backup_filename,
                target_path=await _sqlite_db_path(),
                create_safety_backup=True,
            )
        elif db_type == "postgres":
            restore_result = await self.repository.restore_postgres_backup(
                catalog=location.catalog,
                schema=location.schema,
                volume_name=location.volume_name,
                backup_filename=backup_filename,
                session=db_session,
            )
        else:
            return _unsupported(db_type)

        if not restore_result["success"]:
            return restore_result

        # CRITICAL: invalidate stale connections to the replaced SQLite file.
        if db_type == "sqlite":
            await _dispose_sqlite_pool()

        logger.info(
            f"Database imported successfully from {location.dotted}/{backup_filename}"
        )
        result: dict[str, object] = {
            "success": True,
            "imported_from": f"{location.files_path}/{backup_filename}",
            "backup_filename": backup_filename,
            "volume_path": location.dotted,
            "timestamp": datetime.now().isoformat(),
            "database_type": db_type,
        }
        # Additional info, depending on the database type
        if "restored_size" in restore_result:
            result["size_mb"] = round(
                restore_result["restored_size"] / _BYTES_PER_MB, 2
            )
        if "restored_tables" in restore_result:
            result["restored_tables"] = restore_result["restored_tables"]
        return result

    async def list_backups(
        self, catalog: str, schema: str, volume_name: str
    ) -> Dict[str, Any]:
        """
        List all database backups in a Databricks volume.

        Args:
            catalog: Databricks catalog name
            schema: Databricks schema name
            volume_name: Volume name

        Returns:
            List of available backups
        """
        try:
            # Use repository to list backups
            backups = await self.repository.list_backups(catalog, schema, volume_name)

            # Databricks URLs for each backup, using unified auth
            location = VolumeLocation(catalog, schema, volume_name)
            volume_url = location.browse_url(await _workspace_url())

            formatted_backups = [
                {
                    "filename": backup["filename"],
                    "size_mb": round(backup["size"] / _BYTES_PER_MB, 2),
                    "created_at": backup["created_at"].isoformat(),
                    "databricks_url": f"{volume_url}/{backup['filename']}",
                    "backup_type": backup.get("backup_type", "unknown"),
                }
                for backup in backups
            ]

            return {
                "success": True,
                "backups": formatted_backups,
                "volume_path": location.dotted,
                "total_backups": len(formatted_backups),
            }

        except Exception as e:
            logger.error(f"Error listing backups: {e}")
            return {"success": False, "error": str(e)}

    async def get_database_info(
        self, session: Optional[AsyncSession] = None
    ) -> Dict[str, Any]:
        """
        Get information about the current database.

        Args:
            session: Optional database session (for PostgreSQL)

        Returns:
            Database information and statistics
        """
        try:
            lakebase = await _lakebase_status()
            db_session = session if session else self.session
            db_type = DatabaseBackupRepository.get_database_type(
                session or self.session
            )
            # The session may be SQLite even when Lakebase is configured, if
            # the Lakebase connection failed.
            actual_session_db_type = self._session_backend()

            logger.debug(
                f"[SERVICE] lakebase_enabled={lakebase.enabled}, db_type={db_type}, actual_session_db_type={actual_session_db_type}"
            )

            # Check Lakebase FIRST - if config says enabled, ALWAYS report
            # Lakebase as the backend.  The session may have silently fallen
            # back to SQLite when the Lakebase connection fails, but the
            # Database Management page must reflect the configured state.
            if lakebase.enabled:
                return await self._lakebase_info(
                    db_session, actual_session_db_type, lakebase
                )
            if db_type == "sqlite":
                return await self._sqlite_info()
            if db_type == "postgres":
                return await self._session_info(db_session, "postgres")
            return _unsupported(db_type)

        except Exception as e:
            logger.error(f"Error getting database info: {e}")
            return {"success": False, "error": str(e)}

    def _session_backend(self) -> str:
        """'sqlite', 'postgres' or 'unknown': what the injected session is bound to."""
        if not (self.session and self.session.bind):
            return "unknown"
        # AsyncConnection binds carry no .url; they fall to "unknown"
        db_url = str(getattr(self.session.bind, "url", "")).lower()
        if "sqlite" in db_url:
            return "sqlite"
        if "postgres" in db_url:
            return "postgres"
        return "unknown"

    async def _session_info(
        self, db_session: AsyncSession, database_type: str
    ) -> dict[str, object]:
        """The repository's overview of the database behind ``db_session``."""
        info_result = await self.repository.get_database_info(session=db_session)
        if not info_result["success"]:
            return info_result
        return info_summary(database_type, info_result)

    async def _lakebase_info(
        self,
        db_session: AsyncSession,
        actual_session_db_type: str,
        lakebase: LakebaseStatus,
    ) -> dict[str, object]:
        """Lakebase as the reported backend, connected or not."""
        if actual_session_db_type == "postgres":
            logger.debug(
                "[SERVICE] Taking Lakebase path - passing session to repository"
            )
            result = await self._session_info(db_session, "lakebase")
            if not result["success"]:
                return result
            result.update(lakebase_enabled=True, lakebase_instance=lakebase.instance)
        else:
            # Lakebase is configured but connection failed (session fell back
            # to SQLite/Postgres).  Report Lakebase as the active backend with
            # a connection error so the UI shows the real state instead of
            # misleading the user.
            logger.warning(
                f"[SERVICE] Lakebase enabled but session is {actual_session_db_type} — connection failed"
            )
            result = info_summary("lakebase", {})
            result.update(
                lakebase_enabled=True,
                lakebase_instance=lakebase.instance,
                connection_error=LAKEBASE_CONNECTION_FAILED,
            )

        if lakebase.endpoint:
            result["lakebase_endpoint"] = lakebase.endpoint
        return result

    async def _sqlite_info(self) -> dict[str, object]:
        """The SQLite file's overview, with its size, dates and path."""
        info_result = await self.repository.get_database_info(
            db_path=await _sqlite_db_path()
        )
        if not info_result["success"]:
            return info_result

        result = info_summary("sqlite", info_result)
        if "size" in info_result:
            result["size_mb"] = round(info_result["size"] / _BYTES_PER_MB, 2)
        if "created_at" in info_result:
            result["created_at"] = info_result["created_at"].isoformat()
        if "modified_at" in info_result:
            result["modified_at"] = info_result["modified_at"].isoformat()
        if "path" in info_result:
            result["database_path"] = info_result["path"]
        return result

    async def run_housekeeping(self, cutoff_date: str) -> Dict[str, Any]:
        """
        Delete old execution data (history, traces, logs, LLM logs, billing,
        HITL approvals) older than cutoff_date, plus chat history and uploaded
        knowledge embeddings (both independent of executionhistory, purged by
        their own age). documentation_embeddings is deliberately NOT purged — it
        is seeded built-in reference docs, re-created on startup.

        Order matters: every table that has a FK to executionhistory must be
        cleared before the parent execution history rows, otherwise the DELETE
        on executionhistory raises a FOREIGN KEY constraint failure. The FK
        children are: execution_trace, llm_usage_billing (no ON DELETE CASCADE),
        hitl_approvals (CASCADE on fresh DBs only), plus taskstatus + errortrace
        which the history repo deletes explicitly. chat_history and
        knowledge_embeddings have no FK to executionhistory, so their delete
        order is not constrained.

        Args:
            cutoff_date: ISO format date string (e.g. "2025-01-01")

        Returns:
            Summary of deleted records per table
        """
        try:
            cutoff = datetime.fromisoformat(cutoff_date)
            deleted = await purge_older_than(cutoff)

            total = sum(deleted.values())
            logger.info(
                f"Housekeeping completed: {total} total records deleted (cutoff: {cutoff_date})"
            )
            return {
                "success": True,
                "cutoff_date": cutoff_date,
                "deleted": deleted,
                "total_deleted": total,
            }
        except ValueError as e:
            logger.error(f"Invalid cutoff date format: {e}")
            return {
                "success": False,
                "error": f"Invalid date format: {cutoff_date}. Use ISO format (YYYY-MM-DD).",
            }
        except Exception as e:
            logger.error(f"Error during housekeeping: {e}", exc_info=True)
            return {"success": False, "error": str(e)}

    async def check_user_permission(
        self,
        user_email: Optional[str],
        session: Optional[AsyncSession] = None,
        user_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Check if a user has permission to access Database Management features.

        Current logic: Always allow access for all users
        Future: Will check if user belongs to admin group/role

        Args:
            user_email: Email of the user to check
            session: Optional database session

        Returns:
            Permission status and environment info
        """
        try:
            # For now, always grant access to all users
            # TODO: In the future, check if user belongs to admin group
            has_permission = True
            permission_reason = "Database Management is available to all users (admin group check coming in future)"

            logger.info(
                f"Database Management permission check for {user_email}: GRANTED (no restrictions currently)"
            )

            return {
                "has_permission": has_permission,
                "user_email": user_email,
                "reason": permission_reason,
            }

        except Exception as e:
            logger.error(f"Error checking database management permission: {e}")
            # Even on error, allow access for now
            return {
                "has_permission": True,
                "user_email": user_email,
                "reason": "Permission check failed - defaulting to allow access",
            }
