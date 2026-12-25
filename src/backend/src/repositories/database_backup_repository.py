"""
Database Backup Repository for handling backup operations with Databricks volumes.

The class lives here because callers and tests import it from this path and
patch ``DatabricksVolumeRepository`` in this module. The work it delegates is in
the ``database_backup`` package: the SQL dump, the SQLite export, the SQLite and
PostgreSQL restores, and the database info readers.

The broad ``except`` blocks stay in this module on purpose: each one is the
point where a failed backup or restore is turned into a result for the caller.
"""

import asyncio
import json
import os
import sqlite3
import traceback
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Set

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.repositories.database_backup.common import path_exists
from src.repositories.database_backup.database_info import (
    postgres_database_info,
    sqlite_database_info,
)
from src.repositories.database_backup.postgres_restore import restore_json_tables
from src.repositories.database_backup.sql_dump import build_postgres_sql_dump
from src.repositories.database_backup.sqlite_export import (
    build_sqlite_from_postgres,
    new_temp_db_path,
)
from src.repositories.database_backup.sqlite_restore import (
    SKIP_TABLES,
    backup_table_names,
    copy_backup_table,
    read_system_admin,
    validate_sqlite_file,
)
from src.repositories.databricks_volume_repository import DatabricksVolumeRepository
from src.utils.sql_backup_format import BackupFormatError, restore_statements
from src.utils.sql_identifiers import SAFE_IDENTIFIER_RE, validate_identifier

logger = LoggerManager.get_instance().system


class DatabaseBackupRepository:
    """Repository for database backup operations with Databricks Unity Catalog volumes."""

    # Valid SQL identifiers (alphanumeric and underscores only): the shared rule.
    _SAFE_IDENTIFIER_RE = SAFE_IDENTIFIER_RE

    def __init__(self, session: AsyncSession, user_token: Optional[str] = None):
        """Initialize the repository with session and volume repository.

        Args:
            session: Database session from service layer
            user_token: Optional user token for OBO authentication
        """
        self.session = session
        self.volume_repo = DatabricksVolumeRepository(user_token=user_token)
        self.user_token = user_token

    @classmethod
    def _validate_identifier(cls, name: str, kind: str = "identifier") -> str:
        """Validate a SQL identifier (table name, column name) to prevent injection.

        Args:
            name: The identifier to validate
            kind: Description for error messages (e.g. 'table name', 'column name')

        Returns:
            The validated identifier string

        Raises:
            ValueError: If the identifier contains unsafe characters
        """
        return validate_identifier(name, kind)

    @staticmethod
    def dialect_name(session: AsyncSession) -> str:
        """The SQLAlchemy dialect ``session`` is bound to; '' when it has none."""
        try:
            name = session.get_bind().dialect.name
        except Exception:  # noqa: BLE001 — no usable bind: say so, never guess
            return ""
        return name if isinstance(name, str) else ""

    @staticmethod
    def get_database_type(session: AsyncSession) -> str:
        """'sqlite', 'postgres' or 'unknown': the database ``session`` talks to.

        Asked of the session, never of ``settings.DATABASE_URI``. Inside
        Databricks Apps that URI names the boot SQLite file while every request
        runs on Lakebase, so reading it made export, import and housekeeping act
        on a file no request uses.
        """
        name = DatabaseBackupRepository.dialect_name(session)
        return {"sqlite": "sqlite", "postgresql": "postgres"}.get(name, "unknown")

    async def get_current_schema(self, session: Optional[AsyncSession] = None) -> str:
        """The schema unqualified table names resolve to on a PostgreSQL session."""
        db_session = session if session else self.session
        result = await db_session.execute(text("SELECT current_schema()"))
        return str(result.scalar() or "")

    async def create_sqlite_backup(
        self,
        source_path: str,
        catalog: str,
        schema: str,
        volume_name: str,
        backup_filename: str,
    ) -> Dict[str, Any]:
        """
        Create a backup of SQLite database and upload to Databricks volume.

        Args:
            source_path: Path to the source database file
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name for the backup file

        Returns:
            Backup creation result
        """
        try:
            # Read the SQLite database file
            if not await path_exists(source_path):
                return {
                    "success": False,
                    "error": f"Database file not found at {source_path}",
                }

            # Checkpoint WAL to merge all changes into main database file
            # This ensures we get all recent data, not just checkpointed data
            try:
                conn = sqlite3.connect(source_path)
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                conn.close()
                logger.info(f"WAL checkpoint completed for {source_path}")
            except Exception as wal_error:
                logger.warning(
                    f"WAL checkpoint failed (may not be in WAL mode): {wal_error}"
                )
                # Continue anyway - database might not be using WAL mode

            db_content = await asyncio.to_thread(Path(source_path).read_bytes)

            original_size = len(db_content)
            logger.info(
                f"Read database file: {source_path}, size: {original_size} bytes"
            )

            # Upload to Databricks volume using API
            upload_result = await self.volume_repo.upload_file_to_volume(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
                file_content=db_content,
            )

            if not upload_result["success"]:
                return upload_result

            logger.info(
                f"SQLite backup uploaded successfully to volume: {catalog}.{schema}.{volume_name}/{backup_filename}"
            )

            return {
                "success": True,
                "backup_path": upload_result["path"],
                "backup_size": original_size,
                "database_type": "sqlite",
                "catalog": catalog,
                "schema": schema,
                "volume": volume_name,
                "filename": backup_filename,
            }

        except Exception as e:
            logger.error(f"Error creating SQLite backup: {e}")
            return {"success": False, "error": str(e)}

    async def create_postgres_backup(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        backup_filename: str,
        export_format: str = "sql",
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Create a backup of PostgreSQL database and upload to Databricks volume.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name for the backup file
            export_format: Export format ('sql' or 'sqlite')
            session: Optional database session (uses stored session if not provided)

        Returns:
            Backup creation result
        """
        try:
            # Use provided session or stored session
            db_session = session if session else self.session

            if export_format == "sqlite":
                # Create a SQLite database from PostgreSQL data
                return await self._create_postgres_to_sqlite_backup(
                    db_session, catalog, schema, volume_name, backup_filename
                )

            dump = await build_postgres_sql_dump(db_session)

            # Upload to Databricks volume using API
            upload_result = await self.volume_repo.upload_file_to_volume(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
                file_content=dump.content,
            )

            if not upload_result["success"]:
                return upload_result

            logger.info(
                f"PostgreSQL SQL backup uploaded successfully to volume: {catalog}.{schema}.{volume_name}/{backup_filename}"
            )

            return {
                "success": True,
                "backup_path": upload_result["path"],
                "backup_size": len(dump.content),
                "database_type": "postgres",
                "table_count": dump.table_count,
                "total_rows": dump.total_rows,
                "catalog": catalog,
                "schema": schema,
                "volume": volume_name,
                "filename": backup_filename,
            }

        except Exception as e:
            logger.error(f"Error creating PostgreSQL backup: {e}")
            return {"success": False, "error": str(e)}

    async def _create_postgres_to_sqlite_backup(
        self,
        session: AsyncSession,
        catalog: str,
        schema: str,
        volume_name: str,
        backup_filename: str,
    ) -> Dict[str, Any]:
        """
        Create a SQLite database from PostgreSQL data.

        Args:
            session: PostgreSQL database session
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name for the backup file

        Returns: Backup creation result
        """
        tmp_path: Optional[str] = None
        try:
            tmp_path = new_temp_db_path()
            export = await build_sqlite_from_postgres(session, tmp_path)

            db_content = await asyncio.to_thread(Path(tmp_path).read_bytes)

            # Clean up temp file
            os.unlink(tmp_path)

            # Upload to Databricks volume
            upload_result = await self.volume_repo.upload_file_to_volume(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
                file_content=db_content,
            )

            if not upload_result["success"]:
                return upload_result

            logger.info(
                f"PostgreSQL data exported as SQLite to volume: {catalog}.{schema}.{volume_name}/{backup_filename}"
            )

            return {
                "success": True,
                "backup_path": upload_result["path"],
                "backup_size": len(db_content),
                "database_type": "sqlite",
                "source_type": "postgres",
                "table_count": export.table_count,
                "total_rows": export.total_rows,
                "catalog": catalog,
                "schema": schema,
                "volume": volume_name,
                "filename": backup_filename,
            }

        except Exception as e:
            logger.error(f"Error creating SQLite backup from PostgreSQL: {e}")
            # Clean up temp file if it exists
            if tmp_path is not None and await path_exists(tmp_path):
                os.unlink(tmp_path)
            return {"success": False, "error": str(e)}

    async def _upload_safety_backup(
        self, catalog: str, schema: str, volume_name: str, target_path: str
    ) -> None:
        """Copy the live database to the volume before a restore replaces rows."""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        current_db = await asyncio.to_thread(Path(target_path).read_bytes)

        safety_filename = f"safety_backup_{timestamp}.db"
        await self.volume_repo.upload_file_to_volume(
            catalog=catalog,
            schema=schema,
            volume_name=volume_name,
            file_name=safety_filename,
            file_content=current_db,
        )
        logger.info(f"Created safety backup in volume: {safety_filename}")

    @staticmethod
    async def _read_current_admin(
        target_path: str,
    ) -> Optional[Dict[str, object]]:
        """The live database's system admin, or None; an unreadable one only warns."""
        if not await path_exists(target_path):
            return None
        try:
            return read_system_admin(target_path)
        except sqlite3.Error as exc:
            logger.warning(f"[IMPORT] Could not read current admin info: {exc}")
            return None

    @staticmethod
    def _import_backup_tables(
        backup_path: str,
        target_path: str,
        current_admin_info: Optional[Mapping[str, object]],
    ) -> List[str]:
        """Copy each backup table into the target; return the tables imported.

        A table that fails is logged and skipped, and the others still go in.
        Everything is committed together at the end.
        """
        backup_conn = sqlite3.connect(backup_path)
        try:
            target_conn = sqlite3.connect(target_path)
            try:
                backup_cursor = backup_conn.cursor()
                target_cursor = target_conn.cursor()

                tables = backup_table_names(backup_cursor)
                logger.info(f"[IMPORT] Found {len(tables)} tables to import: {tables}")

                imported_tables: List[str] = []
                for table_name in tables:
                    if table_name in SKIP_TABLES:
                        logger.info(f"[IMPORT] Skipping system table: {table_name}")
                        continue

                    logger.info(f"[IMPORT] Importing table: {table_name}")
                    try:
                        copy_backup_table(
                            backup_cursor, target_cursor, table_name, current_admin_info
                        )
                        imported_tables.append(table_name)
                    except Exception as table_error:
                        # Per-table isolation: any failure skips this table only.
                        logger.error(
                            f"[IMPORT] Error importing table {table_name}: {table_error}"
                        )
                        logger.error(f"[IMPORT] Traceback: {traceback.format_exc()}")

                target_conn.commit()
                logger.info(
                    f"[IMPORT] Successfully committed changes for {len(imported_tables)} tables"
                )
            finally:
                target_conn.close()
        finally:
            backup_conn.close()

        logger.info("[IMPORT] ✓ Import completed successfully")
        return imported_tables

    async def restore_sqlite_backup(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        backup_filename: str,
        target_path: str,
        create_safety_backup: bool = True,
    ) -> Dict[str, Any]:
        """
        Restore a SQLite database from a Databricks volume backup.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name of the backup file
            target_path: Path where the database should be restored
            create_safety_backup: Whether to create a backup of current database

        Returns:
            Restore operation result
        """
        try:
            # Download backup from Databricks volume
            download_result = await self.volume_repo.download_file_from_volume(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
            )

            if not download_result["success"]:
                return download_result

            backup_content = download_result["content"]

            # Write to a temp file first, so the backup can be checked as SQLite
            tmp_path = new_temp_db_path(backup_content)
            try:
                validate_sqlite_file(tmp_path)
            except sqlite3.Error as e:
                os.unlink(tmp_path)
                return {"success": False, "error": f"Invalid SQLite database file: {e}"}

            # Create safety backup if requested and current database exists
            if create_safety_backup and await path_exists(target_path):
                await self._upload_safety_backup(
                    catalog, schema, volume_name, target_path
                )

            # Table-by-table copy instead of file replacement: replacing the file
            # breaks existing database connections (disk I/O errors).
            current_admin_info = await self._read_current_admin(target_path)

            try:
                self._import_backup_tables(tmp_path, target_path, current_admin_info)
            except Exception as import_error:
                logger.error(
                    f"[IMPORT] Error during table-by-table import: {import_error}"
                )
                logger.error(f"[IMPORT] Traceback: {traceback.format_exc()}")
                os.unlink(tmp_path)
                return {
                    "success": False,
                    "error": f"Failed to import database: {import_error}",
                }

            # Clean up temp file
            os.unlink(tmp_path)

            logger.info("SQLite database restored successfully from volume backup")

            return {
                "success": True,
                "restored_from": f"{catalog}.{schema}.{volume_name}/{backup_filename}",
                "restored_size": len(backup_content),
                "database_type": "sqlite",
            }

        except Exception as e:
            logger.error(f"Error restoring SQLite backup: {e}")
            return {"success": False, "error": str(e)}

    async def restore_postgres_backup(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        backup_filename: str,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Restore a PostgreSQL database from a Databricks volume backup.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name of the backup file
            session: Optional database session (uses stored session if not provided)

        Returns:
            Restore operation result
        """
        # Use provided session or stored session
        db_session = session if session else self.session
        try:
            # Download backup from Databricks volume
            download_result = await self.volume_repo.download_file_from_volume(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
            )

            if not download_result["success"]:
                return download_result

            backup_content = download_result["content"]
            location = f"{catalog}.{schema}.{volume_name}/{backup_filename}"

            # Check if it's SQL or JSON format
            if backup_filename.endswith(".sql"):
                return await self._restore_sql_backup(
                    db_session, backup_content, backup_filename, location
                )
            return await self._restore_json_backup(db_session, backup_content, location)

        except Exception as e:
            logger.error(f"Error restoring PostgreSQL backup: {e}")
            await db_session.rollback()
            return {"success": False, "error": str(e)}

    async def _restore_sql_backup(
        self,
        db_session: AsyncSession,
        backup_content: bytes,
        backup_filename: str,
        location: str,
    ) -> Dict[str, object]:
        """Run a ``.sql`` backup's statements; all of them or none."""
        # Only the statement shapes the exporter writes are run (see
        # utils/sql_backup_format): a file holding anything else is
        # refused whole, before a single statement executes.
        try:
            statements = restore_statements(backup_content.decode("utf-8"))
        except (BackupFormatError, UnicodeDecodeError) as exc:
            logger.warning("Refusing SQL backup %s: %s", backup_filename, exc)
            return {
                "success": False,
                "error": "Backup file is not a Kasal SQL backup; nothing was restored",
            }

        restored_names: Set[str] = set()
        total_rows = 0
        for number, stmt in enumerate(statements, start=1):
            try:
                # text() would read ':word' inside a value as a bind
                # parameter (compact JSON like {"n":5}); escape every colon.
                await db_session.execute(text(stmt.sql.replace(":", r"\:")))
            except Exception:  # noqa: BLE001 — reported, never half-applied
                # PostgreSQL aborts the transaction on the first failure, so
                # carrying on (as this used to) restored nothing after it
                # while still reporting success.
                logger.exception("Restore failed at statement %d", number)
                await db_session.rollback()
                return {
                    "success": False,
                    "error": f"Restore failed at statement {number}; rolled back",
                }
            if stmt.insert_table:
                restored_names.add(stmt.insert_table)
                total_rows += 1

        await db_session.commit()

        return {
            "success": True,
            "restored_from": location,
            "database_type": "postgres",
            "restored_tables": list(restored_names),
            "total_rows": total_rows,
        }

    async def _restore_json_backup(
        self,
        db_session: AsyncSession,
        backup_content: bytes,
        location: str,
    ) -> Dict[str, object]:
        """Restore a legacy JSON backup (``database_type`` must be postgres)."""
        backup_data = json.loads(backup_content)

        if backup_data.get("database_type") != "postgres":
            return {
                "success": False,
                "error": "Backup file is not a PostgreSQL backup",
            }

        restored_tables = await restore_json_tables(db_session, backup_data["tables"])
        await db_session.commit()

        return {
            "success": True,
            "restored_from": location,
            "database_type": "postgres",
            "restored_tables": restored_tables,
        }

    async def list_backups(
        self, catalog: str, schema: str, volume_name: str, prefix: str = "kasal_backup_"
    ) -> List[Dict[str, Any]]:
        """
        List all backup files in a Databricks volume.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            prefix: Filename prefix to filter backups

        Returns:
            List of backup file information
        """
        try:
            # List volume contents using API
            list_result = await self.volume_repo.list_volume_contents(
                catalog=catalog, schema=schema, volume_name=volume_name
            )

            if not list_result["success"]:
                logger.warning(
                    f"Failed to list volume contents: {list_result.get('error')}"
                )
                return []

            backups = []
            for file_info in list_result.get("files", []):
                filename = file_info.get("name", "")

                # Filter for backup files
                if (
                    filename.startswith(prefix)
                    and (
                        filename.endswith(".db")
                        or filename.endswith(".json")
                        or filename.endswith(".sql")
                    )
                    and not file_info.get("is_directory", False)
                ):

                    # Determine backup type
                    backup_type = "unknown"
                    if filename.endswith(".db"):
                        backup_type = "sqlite"
                    elif filename.endswith(".json"):
                        backup_type = "postgres_json"
                    elif filename.endswith(".sql"):
                        backup_type = "postgres_sql"

                    # Try to extract timestamp from filename
                    try:
                        timestamp_str = filename.replace(prefix, "").split(".")[0]
                        created_time = datetime.strptime(timestamp_str, "%Y%m%d_%H%M%S")
                    except Exception:
                        # Use modification time if available
                        mod_time = file_info.get("modification_time")
                        created_time = (
                            datetime.fromtimestamp(mod_time / 1000)
                            if mod_time
                            else datetime.now()
                        )

                    backups.append(
                        {
                            "filename": filename,
                            "path": file_info.get("path"),
                            "size": file_info.get("file_size", 0),
                            "created_at": created_time,
                            "backup_type": backup_type,
                        }
                    )

            # Sort by creation time, most recent first
            backups.sort(key=lambda x: x["created_at"], reverse=True)

            return backups

        except Exception as e:
            logger.error(f"Error listing backups: {e}")
            return []

    async def delete_backup(
        self, catalog: str, schema: str, volume_name: str, backup_filename: str
    ) -> Dict[str, Any]:
        """
        Delete a backup file from Databricks volume.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name of the backup file to delete

        Returns:
            Deletion result
        """
        try:
            # Validate filename to prevent issues
            if (
                ".." in backup_filename
                or "/" in backup_filename
                or "\\" in backup_filename
            ):
                return {"success": False, "error": "Invalid backup filename"}

            # Delete from volume using API
            delete_result = await self.volume_repo.delete_volume_file(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
            )

            if delete_result["success"]:
                logger.info(f"Deleted backup: {backup_filename}")

            return delete_result

        except Exception as e:
            logger.error(f"Error deleting backup: {e}")
            return {"success": False, "error": str(e)}

    async def cleanup_old_backups(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        keep_count: int = 5,
        prefix: str = "kasal_backup_",
    ) -> Dict[str, Any]:
        """
        Clean up old backup files in volume, keeping only the most recent ones.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            keep_count: Number of recent backups to keep
            prefix: Filename prefix to filter backups

        Returns:
            Cleanup result with list of deleted files
        """
        try:
            backups = await self.list_backups(catalog, schema, volume_name, prefix)

            if len(backups) <= keep_count:
                return {
                    "success": True,
                    "deleted": [],
                    "message": f"No cleanup needed, only {len(backups)} backups exist",
                }

            # Delete older backups
            deleted = []
            for backup in backups[keep_count:]:
                result = await self.delete_backup(
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    backup_filename=backup["filename"],
                )
                if result["success"]:
                    deleted.append(backup["filename"])

            logger.info(f"Cleaned up {len(deleted)} old backups")

            return {
                "success": True,
                "deleted": deleted,
                "message": f"Deleted {len(deleted)} old backups",
            }

        except Exception as e:
            logger.error(f"Error cleaning up old backups: {e}")
            return {"success": False, "error": str(e)}

    def _info_db_type(
        self, db_path: Optional[str], session: Optional[AsyncSession]
    ) -> str:
        """Which database ``get_database_info`` reads: explicit path, explicit session, or own session."""
        # Priority: explicit db_path (SQLite) > explicit session (PostgreSQL/Lakebase) > own session
        if db_path is not None:
            logger.debug(
                f"[DB INFO] Using SQLite (explicit db_path provided: {db_path})"
            )
            return "sqlite"
        if session is not None:
            logger.debug(
                "[DB INFO] Using PostgreSQL/Lakebase (explicit session provided)"
            )
            return "postgres"
        db_type = self.get_database_type(self.session)
        logger.debug(f"[DB INFO] Using database type of the session: {db_type}")
        return db_type

    @staticmethod
    async def _resolve_sqlite_path(db_path: Optional[str]) -> str:
        """``db_path`` as given, or the configured SQLite file as an absolute path."""
        if db_path is not None:
            return db_path

        from src.config.settings import settings

        resolved = settings.SQLITE_DB_PATH or "./app.db"  # Fallback default
        # Ensure absolute path
        resolved = await asyncio.to_thread(os.path.abspath, resolved)
        logger.info(f"[DB INFO] db_path was None, using settings: {resolved}")
        return resolved

    async def get_database_info(
        self, db_path: Optional[str] = None, session: Optional[AsyncSession] = None
    ) -> Dict[str, Any]:
        """
        Get information about the database.

        Args:
            db_path: Path to the SQLite database file (for SQLite)
            session: Database session (for PostgreSQL/Lakebase)

        Returns:
            Database information
        """
        try:
            logger.debug(
                f"[DB INFO] get_database_info called with db_path={db_path}, session={session is not None}"
            )
            db_type = self._info_db_type(db_path, session)

            # Use provided session or stored session for PostgreSQL/Lakebase
            db_session = session if session else self.session

            if db_type == "sqlite":
                sqlite_path = await self._resolve_sqlite_path(db_path)
                if not sqlite_path or not await path_exists(sqlite_path):
                    return {
                        "success": False,
                        "error": f"Database file not found at {sqlite_path}",
                    }
                return await asyncio.to_thread(sqlite_database_info, sqlite_path)

            if db_type == "postgres" and db_session:
                return await postgres_database_info(db_session)

            return {
                "success": False,
                "error": f"Unsupported database type: {db_type}",
            }

        except Exception as e:
            logger.error(f"Error getting database info: {e}")
            return {"success": False, "error": str(e)}
