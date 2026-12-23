"""
Database Management Service for export/import operations with Databricks volumes.
"""

import asyncio
import os
from datetime import datetime
from typing import Any, Dict, Optional, cast

from sqlalchemy.engine import CursorResult, Result
from sqlalchemy.ext.asyncio import AsyncSession

from src.config.settings import settings
from src.core.exceptions import BadRequestError
from src.core.logger import LoggerManager
from src.repositories.database_backup_repository import DatabaseBackupRepository

# DatabricksRoleService import removed - no longer checking Can Manage permission
# Future: Will implement admin group check
# Session is now injected via dependency injection, not created here

logger = LoggerManager.get_instance().system


def _rowcount(result: Result[Any]) -> int:
    """Rows affected by a DML statement (its Result is a CursorResult)."""
    return cast(CursorResult[Any], result).rowcount


_SCHEMA_NOT_COVERED = (
    "{action} is not available for this database: in-app backup and restore "
    "only cover PostgreSQL tables in schema 'public', and this database keeps "
    "them in '{schema}' (Lakebase does). Protect a Lakebase database with "
    "Lakebase point-in-time restore or a branch instead."
)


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
        try:
            # Generate backup filename with timestamp and appropriate extension
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

            if db_type == "sqlite":
                # Get SQLite database path from settings, fallback to default
                db_path = settings.SQLITE_DB_PATH
                if not db_path:
                    db_path = "./app.db"  # Default SQLite path

                # Ensure absolute path (blocking os.path calls: off the loop)
                db_path = await asyncio.to_thread(os.path.abspath, db_path)

                if not await asyncio.to_thread(os.path.exists, db_path):
                    return {
                        "success": False,
                        "error": f"Database file not found at {db_path}",
                    }

                # Get database size before export
                size_bytes = await asyncio.to_thread(os.path.getsize, db_path)
                db_size = size_bytes / (1024 * 1024)  # Size in MB

                # For SQLite, native format is always .db
                backup_filename = f"kasal_backup_{timestamp}.db"

                # Use repository to create SQLite backup
                backup_result = await self.repository.create_sqlite_backup(
                    source_path=db_path,
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    backup_filename=backup_filename,
                )

                original_size_mb = db_size

            elif db_type == "postgres":
                # Determine file extension based on export format
                if export_format == "sqlite":
                    backup_filename = f"kasal_backup_{timestamp}.db"
                    postgres_export_format = "sqlite"
                else:  # Default to SQL
                    backup_filename = f"kasal_backup_{timestamp}.sql"
                    postgres_export_format = "sql"

                backup_result = await self.repository.create_postgres_backup(
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    backup_filename=backup_filename,
                    export_format=postgres_export_format,
                    session=db_session,
                )

                # For PostgreSQL, we don't have an original file size
                original_size_mb = None
            else:
                return {
                    "success": False,
                    "error": f"Unsupported database type: {db_type}",
                }

            if not backup_result["success"]:
                return backup_result

            backup_size_mb = backup_result["backup_size"] / (1024 * 1024)  # Size in MB

            # Generate Databricks URL for the volume using unified auth
            workspace_url = ""
            try:
                from src.utils.databricks_auth import get_auth_context

                auth = await get_auth_context()
                if auth and auth.workspace_url:
                    workspace_url = auth.workspace_url.rstrip("/")
            except Exception as exc:
                logger.debug("Workspace URL unavailable for volume link: %s", exc)
            if not workspace_url:
                workspace_url = "https://your-workspace.databricks.com"

            # Construct the Databricks volume URL for browsing
            # Main volume browse URL (this is the only one that works properly)
            volume_browse_url = (
                f"{workspace_url}/explore/data/volumes/{catalog}/{schema}/{volume_name}"
            )

            # Clean up old backups using repository
            cleanup_result = await self.repository.cleanup_old_backups(
                catalog=catalog, schema=schema, volume_name=volume_name, keep_count=5
            )

            if cleanup_result["success"] and cleanup_result.get("deleted"):
                logger.info(f"Cleaned up old backups: {cleanup_result['deleted']}")

            # Get list of current backups after export
            backups_list = await self.repository.list_backups(
                catalog=catalog, schema=schema, volume_name=volume_name
            )

            # Format backup files with their URLs
            export_files = []
            if backups_list:  # list_backups returns a list, not a dict
                for backup in backups_list:
                    export_files.append(
                        {
                            "filename": backup["filename"],
                            "size_mb": backup.get("size", 0)
                            / (1024 * 1024),  # Convert bytes to MB
                            "created_at": (
                                backup["created_at"].isoformat()
                                if isinstance(backup["created_at"], datetime)
                                else str(backup["created_at"])
                            ),
                        }
                    )

            logger.info(
                f"Database exported successfully to {backup_result['backup_path']} ({backup_size_mb:.2f} MB)"
            )

            result = {
                "success": True,
                "backup_path": backup_result["backup_path"],
                "backup_filename": backup_filename,
                "volume_path": f"{catalog}.{schema}.{volume_name}",
                "volume_browse_url": volume_browse_url,
                "databricks_url": volume_browse_url,  # Keep both for backward compatibility
                "export_files": export_files,
                "size_mb": round(backup_size_mb, 2),
                "timestamp": datetime.now().isoformat(),
                "catalog": catalog,
                "schema": schema,
                "volume": volume_name,
                "database_type": db_type,
            }

            if original_size_mb is not None:
                result["original_size_mb"] = round(original_size_mb, 2)

            return result

        except Exception as e:
            logger.error(f"Error exporting database to volume: {e}")
            return {"success": False, "error": str(e)}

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
        if ".." in backup_filename or "/" in backup_filename or "\\" in backup_filename:
            return {"success": False, "error": "Invalid backup filename"}
        db_session = session if session else self.session
        db_type = await self._backup_database_type(db_session, "Import")
        try:
            # Determine backup type from filename
            backup_type = "unknown"
            if backup_filename.endswith(".db"):
                backup_type = "sqlite"
            elif backup_filename.endswith(".json"):
                backup_type = "postgres_json"
            elif backup_filename.endswith(".sql"):
                backup_type = "postgres_sql"

            # Validate backup type matches current database type
            if db_type == "sqlite" and backup_type != "sqlite":
                return {
                    "success": False,
                    "error": f"Cannot restore {backup_type} backup to SQLite database",
                }
            elif db_type == "postgres" and backup_type not in [
                "postgres_json",
                "postgres_sql",
            ]:
                return {
                    "success": False,
                    "error": f"Cannot restore {backup_type} backup to PostgreSQL database",
                }

            if db_type == "sqlite":
                # Get SQLite database path from settings, fallback to default
                db_path = settings.SQLITE_DB_PATH
                if not db_path:
                    db_path = "./app.db"  # Default SQLite path

                # Ensure absolute path (blocking os.path call: off the loop)
                db_path = await asyncio.to_thread(os.path.abspath, db_path)

                # Use repository to restore SQLite backup
                restore_result = await self.repository.restore_sqlite_backup(
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    backup_filename=backup_filename,
                    target_path=db_path,
                    create_safety_backup=True,
                )

            elif db_type == "postgres":
                restore_result = await self.repository.restore_postgres_backup(
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    backup_filename=backup_filename,
                    session=db_session,
                )
            else:
                return {
                    "success": False,
                    "error": f"Unsupported database type: {db_type}",
                }

            if not restore_result["success"]:
                return restore_result

            # CRITICAL: Dispose pool after SQLite import to invalidate stale connections
            # DO NOT close session here - it causes corruption when SQLite tries to write cleanup
            # operations using the old file descriptor after the database file was replaced
            # Let FastAPI's context manager close the session naturally after response is sent
            if db_type == "sqlite":
                try:
                    # Dispose the engine pool to mark it for disposal
                    # This ensures subsequent requests get fresh connections to the new database file
                    from src.db.session import engine

                    await engine.dispose()
                    logger.info(
                        "Database connection pool disposed - next requests will connect to new database file"
                    )
                except Exception as dispose_error:
                    logger.warning(
                        f"Failed to dispose connection pool: {dispose_error}"
                    )
                    # Continue anyway - import was successful

            logger.info(
                f"Database imported successfully from {catalog}.{schema}.{volume_name}/{backup_filename}"
            )

            result = {
                "success": True,
                "imported_from": f"/Volumes/{catalog}/{schema}/{volume_name}/{backup_filename}",
                "backup_filename": backup_filename,
                "volume_path": f"{catalog}.{schema}.{volume_name}",
                "timestamp": datetime.now().isoformat(),
                "database_type": db_type,
            }

            # Add additional info based on database type
            if "restored_size" in restore_result:
                result["size_mb"] = round(
                    restore_result["restored_size"] / (1024 * 1024), 2
                )
            if "restored_tables" in restore_result:
                result["restored_tables"] = restore_result["restored_tables"]

            return result

        except Exception as e:
            logger.error(f"Error importing database from volume: {e}")
            return {"success": False, "error": str(e)}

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

            # Generate Databricks URLs for each backup using unified auth
            workspace_url = ""
            try:
                from src.utils.databricks_auth import get_auth_context

                auth = await get_auth_context()
                if auth and auth.workspace_url:
                    workspace_url = auth.workspace_url.rstrip("/")
            except Exception as exc:
                logger.debug("Workspace URL unavailable for volume link: %s", exc)
            if not workspace_url:
                workspace_url = "https://your-workspace.databricks.com"

            formatted_backups = []
            for backup in backups:
                databricks_url = f"{workspace_url}/explore/data/volumes/{catalog}/{schema}/{volume_name}/{backup['filename']}"

                formatted_backups.append(
                    {
                        "filename": backup["filename"],
                        "size_mb": round(backup["size"] / (1024 * 1024), 2),
                        "created_at": backup["created_at"].isoformat(),
                        "databricks_url": databricks_url,
                        "backup_type": backup.get("backup_type", "unknown"),
                    }
                )

            return {
                "success": True,
                "backups": formatted_backups,
                "volume_path": f"{catalog}.{schema}.{volume_name}",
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
            # Check if Lakebase is enabled
            # IMPORTANT: Read config directly from database_router to avoid circular dependency
            lakebase_enabled = False
            lakebase_instance = None
            lakebase_config: Dict[str, Any] = {}
            try:
                from src.db.database_router import get_lakebase_config_from_db

                # Use database_router's function which properly handles fallback DB
                lakebase_config = await get_lakebase_config_from_db() or {}
                if lakebase_config:
                    # Lakebase is only truly enabled if migration is completed
                    # This matches the logic in database_router.is_lakebase_enabled()
                    lakebase_enabled = bool(
                        lakebase_config.get("enabled", False)
                        and lakebase_config.get("endpoint")
                        and (
                            lakebase_config.get("migration_completed", False)
                            or lakebase_config.get("database_type") == "lakebase"
                            or lakebase_config.get("instance_status") == "READY"
                        )
                    )
                    lakebase_instance = lakebase_config.get("instance_name")
            except Exception as e:
                logger.warning(f"Could not check Lakebase status: {e}")

            db_type = DatabaseBackupRepository.get_database_type(
                session or self.session
            )

            # Check the actual session type to determine if we're really using Lakebase
            # Even if Lakebase is configured, the session might be SQLite if connection failed
            actual_session_db_type = "unknown"
            if self.session and self.session.bind:
                # AsyncConnection binds carry no .url; they fall to "unknown"
                db_url = str(getattr(self.session.bind, "url", ""))
                if "sqlite" in db_url.lower():
                    actual_session_db_type = "sqlite"
                elif "postgresql" in db_url.lower() or "postgres" in db_url.lower():
                    actual_session_db_type = "postgres"

            logger.debug(
                f"[SERVICE] lakebase_enabled={lakebase_enabled}, db_type={db_type}, actual_session_db_type={actual_session_db_type}"
            )

            # Check Lakebase FIRST - if config says enabled, ALWAYS report
            # Lakebase as the backend.  The session may have silently fallen
            # back to SQLite when the Lakebase connection fails, but the
            # Database Management page must reflect the configured state.
            if lakebase_enabled:
                lakebase_endpoint = lakebase_config.get("endpoint", "")

                if actual_session_db_type == "postgres":
                    logger.debug(
                        "[SERVICE] Taking Lakebase path - passing session to repository"
                    )
                    db_session = session if session else self.session
                    info_result = await self.repository.get_database_info(
                        session=db_session
                    )

                    if not info_result["success"]:
                        return info_result

                    result = {
                        "success": True,
                        "database_type": "lakebase",
                        "tables": info_result.get("tables", {}),
                        "total_tables": info_result.get("total_tables", 0),
                        "memory_backends": info_result.get("memory_backends", []),
                        "lakebase_enabled": True,
                        "lakebase_instance": lakebase_instance,
                    }
                else:
                    # Lakebase is configured but connection failed (session
                    # fell back to SQLite/Postgres).  Report Lakebase as the
                    # active backend with a connection error so the UI shows
                    # the real state instead of misleading the user.
                    logger.warning(
                        f"[SERVICE] Lakebase enabled but session is {actual_session_db_type} — connection failed"
                    )
                    result = {
                        "success": True,
                        "database_type": "lakebase",
                        "tables": {},
                        "total_tables": 0,
                        "memory_backends": [],
                        "lakebase_enabled": True,
                        "lakebase_instance": lakebase_instance,
                        "connection_error": (
                            "Lakebase is configured but the connection failed. "
                            "The app is temporarily using the fallback database. "
                            "Check your Databricks credentials."
                        ),
                    }

                if lakebase_endpoint:
                    result["lakebase_endpoint"] = lakebase_endpoint

            elif db_type == "sqlite":
                # Get SQLite database path from settings, fallback to default
                db_path = settings.SQLITE_DB_PATH

                if not db_path:
                    db_path = "./app.db"  # Default SQLite path

                # Ensure absolute path (blocking os.path call: off the loop)
                db_path = await asyncio.to_thread(os.path.abspath, db_path)

                # Use repository to get database info
                info_result = await self.repository.get_database_info(db_path=db_path)

                if not info_result["success"]:
                    return info_result

                result = {
                    "success": True,
                    "database_type": "sqlite",
                    "tables": info_result.get("tables", {}),
                    "total_tables": info_result.get("total_tables", 0),
                    "memory_backends": info_result.get("memory_backends", []),
                }

                # Add SQLite-specific information
                if "size" in info_result:
                    result["size_mb"] = round(info_result["size"] / (1024 * 1024), 2)
                if "created_at" in info_result:
                    result["created_at"] = info_result["created_at"].isoformat()
                if "modified_at" in info_result:
                    result["modified_at"] = info_result["modified_at"].isoformat()
                if "path" in info_result:
                    result["database_path"] = info_result["path"]

            elif db_type == "postgres":
                # Use provided session or injected session for PostgreSQL
                db_session = session if session else self.session

                # Use repository to get database info
                info_result = await self.repository.get_database_info(
                    session=db_session
                )

                if not info_result["success"]:
                    return info_result

                result = {
                    "success": True,
                    "database_type": "postgres",
                    "tables": info_result.get("tables", {}),
                    "total_tables": info_result.get("total_tables", 0),
                    "memory_backends": info_result.get("memory_backends", []),
                }

            else:
                return {
                    "success": False,
                    "error": f"Unsupported database type: {db_type}",
                }

            return result

        except Exception as e:
            logger.error(f"Error getting database info: {e}")
            return {"success": False, "error": str(e)}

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
            from datetime import datetime as dt

            from sqlalchemy import delete
            from sqlalchemy.future import select

            from src.models.chat_history import ChatHistory
            from src.models.documentation_embedding import KnowledgeEmbedding
            from src.models.execution_history import ExecutionHistory
            from src.models.execution_trace import ExecutionTrace
            from src.models.log import LLMLog
            from src.repositories.billing_repository import BillingRepository
            from src.repositories.execution_history_repository import (
                ExecutionHistoryRepository,
            )
            from src.repositories.execution_logs_repository import (
                ExecutionLogsRepository,
            )
            from src.repositories.hitl_repository import HITLApprovalRepository

            cutoff = dt.fromisoformat(cutoff_date)

            # On SQLite, defer foreign-key enforcement to COMMIT time for this
            # transaction. The deletes below clear every FK child of
            # executionhistory before the parent, but this purge can touch ~1M
            # rows and the app shares ONE SQLite connection (StaticPool), so a
            # concurrent writer can interleave on the shared connection during
            # the long transaction and trip an immediate per-statement FK check.
            # Deferring means FKs are validated once, atomically, at commit —
            # after children and parents are consistently removed. The pragma is
            # transaction-scoped and resets automatically. No-op on PostgreSQL.
            from sqlalchemy import text as _sql_text

            from src.db.session import get_isolated_db_session

            # Run the entire purge on a PRIVATE connection (get_isolated_db_session
            # = a dedicated NullPool engine on SQLite), NOT self.session. The app
            # shares ONE SQLite connection (StaticPool), so when housekeeping ran on
            # it a concurrent crew write/commit interleaved into this long delete
            # transaction and reset the connection-scoped `PRAGMA
            # defer_foreign_keys=ON` — re-enabling per-statement FK checks, so the
            # `DELETE FROM executionhistory` tripped a "FOREIGN KEY constraint
            # failed" even though every child was already cleared. A private
            # connection has no concurrent writer, so the deferred-FK transaction
            # stays intact and the purge is atomic. (PostgreSQL/Lakebase: each
            # checkout is already private, so this just uses the normal factory.)
            async with get_isolated_db_session() as session:
                if DatabaseBackupRepository.get_database_type(session) == "sqlite":
                    await session.execute(_sql_text("PRAGMA defer_foreign_keys=ON"))

                # Instantiate repositories with the isolated session
                history_repo = ExecutionHistoryRepository(session=session)
                logs_repo = ExecutionLogsRepository(session=session)
                billing_repo = BillingRepository(session=session)
                hitl_repo = HITLApprovalRepository(session=session)

                # 1. Delete execution_trace rows that reference executions older than
                #    cutoff. execution_trace has TWO FKs to executionhistory
                #    (run_id -> .id AND job_id -> .job_id), and in practice rows link
                #    via job_id while run_id is NULL — so we MUST delete by both
                #    references (not just run_id) or the executionhistory delete fails
                #    on the job_id FK. We also delete by the trace's own created_at as
                #    a backstop for orphaned/legacy rows.
                old_exec_ids_stmt = select(ExecutionHistory.id).where(
                    ExecutionHistory.created_at < cutoff
                )
                old_exec_jobids_stmt = select(ExecutionHistory.job_id).where(
                    ExecutionHistory.created_at < cutoff
                )
                trace_by_ref_stmt = delete(ExecutionTrace).where(
                    ExecutionTrace.run_id.in_(old_exec_ids_stmt)
                )
                trace_ref_result = await session.execute(trace_by_ref_stmt)
                trace_count = _rowcount(trace_ref_result)

                # Delete traces linked to old executions by job_id (run_id often NULL)
                trace_by_jobid_stmt = delete(ExecutionTrace).where(
                    ExecutionTrace.job_id.in_(old_exec_jobids_stmt)
                )
                trace_jobid_result = await session.execute(trace_by_jobid_stmt)
                trace_count += _rowcount(trace_jobid_result)

                # Also delete any orphaned traces older than cutoff by date
                trace_by_date_stmt = delete(ExecutionTrace).where(
                    ExecutionTrace.created_at < cutoff
                )
                trace_date_result = await session.execute(trace_by_date_stmt)
                trace_count += _rowcount(trace_date_result)

                await session.flush()

                # 2. Delete execution logs older than cutoff
                logs_count = await logs_repo.delete_older_than(cutoff)

                # 3. Delete LLM logs inline (no dedicated repo needed)
                llm_stmt = delete(LLMLog).where(LLMLog.created_at < cutoff)
                llm_result = await session.execute(llm_stmt)
                llm_count = _rowcount(llm_result)

                # 3b. Delete old ChatMode conversation history (no FK to
                #     executionhistory; purged by its own timestamp).
                chat_stmt = delete(ChatHistory).where(ChatHistory.timestamp < cutoff)
                chat_result = await session.execute(chat_stmt)
                chat_count = _rowcount(chat_result)

                # 3c. Delete old uploaded knowledge embeddings (no FK; purged by
                #     created_at). NOTE: documentation_embeddings is intentionally
                #     left alone — it is seeded built-in reference content.
                knowledge_stmt = delete(KnowledgeEmbedding).where(
                    KnowledgeEmbedding.created_at < cutoff
                )
                knowledge_result = await session.execute(knowledge_stmt)
                knowledge_count = _rowcount(knowledge_result)
                await session.flush()

                # 4. Delete billing usage rows that reference old executions.
                #    (FK: llm_usage_billing.execution_id -> executionhistory.job_id,
                #    NO ON DELETE CASCADE) — must go before the executionhistory delete.
                billing_count = await billing_repo.delete_older_than(cutoff)

                # 5. Delete HITL approvals that reference old executions.
                #    (FK: hitl_approvals.execution_id -> executionhistory.job_id;
                #    CASCADE on fresh DBs, but older DBs may lack it — delete explicitly.)
                hitl_count = await hitl_repo.delete_older_than(cutoff)

                # 6. Delete execution history last (cascades to taskstatus + errortrace)
                #    Now safe because all FK references to it are already gone
                history_result = await history_repo.delete_older_than(cutoff)

                await session.commit()

                # 7. VACUUM SQLite to reclaim disk space after bulk deletes. VACUUM
                #    cannot run inside a transaction, so issue it on an AUTOCOMMIT
                #    connection after the purge has committed.
                if DatabaseBackupRepository.get_database_type(session) == "sqlite":
                    try:
                        raw_conn = await session.connection(
                            execution_options={"isolation_level": "AUTOCOMMIT"}
                        )
                        await raw_conn.exec_driver_sql("VACUUM")
                        logger.info("SQLite VACUUM completed — disk space reclaimed")
                    except Exception as vacuum_err:
                        logger.warning(
                            f"SQLite VACUUM failed (non-fatal): {vacuum_err}"
                        )

            deleted = {
                "executionhistory": history_result.get("executionhistory", 0),
                "taskstatus": history_result.get("taskstatus", 0),
                "errortrace": history_result.get("errortrace", 0),
                # Flow method state for the purged runs. flow_states has no FK
                # to executionhistory, so nothing used to reach it and it grew
                # without bound on any workspace that ran flows.
                "flow_states": history_result.get("flow_states", 0),
                "execution_trace": trace_count,
                "execution_logs": logs_count,
                "llmlog": llm_count,
                "llm_usage_billing": billing_count,
                "hitl_approvals": hitl_count,
                "chat_history": chat_count,
                "knowledge_embeddings": knowledge_count,
            }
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
