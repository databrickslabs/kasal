"""
Database Backup Repository for handling backup operations with Databricks volumes.
"""

import asyncio
import json
import os
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.repositories.databricks_volume_repository import DatabricksVolumeRepository
from src.utils.sql_backup_format import BackupFormatError, restore_statements
from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import SAFE_IDENTIFIER_RE, validate_identifier
from src.utils.sqlite_backup_values import sqlite_row_values

logger = LoggerManager.get_instance().system


async def _path_exists(path: str) -> bool:
    """``os.path.exists`` off the event loop."""
    return await asyncio.to_thread(os.path.exists, path)


async def _public_column_rows(
    session: AsyncSession,
) -> Dict[str, List[Tuple[str, str, str]]]:
    """``{table: [(column, data_type, is_nullable), ...]}`` for every public table.

    One catalogue read for the whole schema, in column order, instead of one
    query per table. Tables with no readable columns are absent from the map.
    """
    result = await session.execute(
        text(
            "SELECT table_name, column_name, data_type, is_nullable "
            "FROM information_schema.columns "
            "WHERE table_schema = 'public' "
            "ORDER BY table_name, ordinal_position"
        )
    )
    by_table: Dict[str, List[Tuple[str, str, str]]] = {}
    for table_name, column, data_type, nullable in result.fetchall():
        by_table.setdefault(table_name, []).append((column, data_type, nullable))
    return by_table


def _sqlite_insert(table: str, column_names: List[str]) -> str:
    """``INSERT INTO <table> (<cols>) VALUES (?, ...)`` with bound placeholders.

    The names must already be validated; the values are bound at execute time.
    """
    return (
        SQL("INSERT INTO {t} ({cols}) VALUES ({vals})")
        .format(
            t=Identifier(table, quote=False),
            cols=SQL(",").join(Identifier(col, quote=False) for col in column_names),
            vals=SQL(",").join(SQL("?") for _ in column_names),
        )
        .render("sqlite")
    )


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

    @classmethod
    def _column_names(cls, pragma_rows: List[tuple]) -> List[str]:
        """Column names from ``PRAGMA table_info`` rows, each validated.

        On restore they come from the uploaded file, so they are checked before
        the target table is cleared: a hostile name skips that table intact.
        """
        return [
            cls._validate_identifier(str(row[1]), "column name") for row in pragma_rows
        ]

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
            if not await _path_exists(source_path):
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
            # Build SQL dump content
            sql_content = []

            # Add header
            sql_content.append("-- PostgreSQL database backup")
            sql_content.append(f"-- Generated by Kasal on {datetime.now().isoformat()}")
            sql_content.append("-- ")
            sql_content.append("")
            sql_content.append("SET statement_timeout = 0;")
            sql_content.append("SET lock_timeout = 0;")
            sql_content.append("SET client_encoding = 'UTF8';")
            sql_content.append("SET standard_conforming_strings = on;")
            sql_content.append("SET check_function_bodies = false;")
            sql_content.append("SET client_min_messages = warning;")
            sql_content.append("")

            # Get all tables
            result = await db_session.execute(
                text(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
                )
            )
            tables = [row[0] for row in result.fetchall()]
            # Every table's columns in one catalogue read, not one per table.
            columns_by_table = await _public_column_rows(db_session)

            total_rows = 0

            for table in tables:
                # Validate table name from pg_tables (defense-in-depth)
                self._validate_identifier(table, "table name")
                name = Identifier(table, quote=False)

                sql_content.append(f"-- Table: {table}")
                sql_content.append("")

                # Column names for the INSERT statements, from the bulk read above
                column_names = [col for col, _, _ in columns_by_table.get(table, [])]
                for col_name in column_names:
                    self._validate_identifier(col_name, "column name")

                # Disable triggers and constraints for this table
                sql_content.append(
                    SQL("ALTER TABLE {t} DISABLE TRIGGER ALL;")
                    .format(t=name)
                    .render("postgresql")
                )
                sql_content.append(
                    SQL("DELETE FROM {t};").format(t=name).render("postgresql")
                )
                sql_content.append("")

                # Get table data (table name validated above)
                result = await db_session.execute(
                    text(SQL("SELECT * FROM {t}").format(t=name).render("postgresql"))
                )
                rows = result.fetchall()

                if rows:
                    # Generate INSERT statements
                    for row in rows:
                        values = []
                        for i, value in enumerate(row):
                            if value is None:
                                values.append("NULL")
                            elif isinstance(value, (int, float)):
                                values.append(str(value))
                            elif isinstance(value, bool):
                                values.append("TRUE" if value else "FALSE")
                            elif isinstance(value, datetime):
                                values.append(f"'{value.isoformat()}'")
                            elif isinstance(value, dict):
                                # Handle JSON/JSONB columns
                                import json

                                json_str = json.dumps(value).replace("'", "''")
                                values.append(f"'{json_str}'::jsonb")
                            else:
                                # Escape single quotes in strings
                                escaped_value = str(value).replace("'", "''")
                                values.append(f"'{escaped_value}'")

                        # Dump text: identifiers validated, values quote-doubled above.
                        insert_stmt = (
                            SQL("INSERT INTO {t} ({cols}) VALUES ({vals});")
                            .format(
                                t=name,
                                cols=SQL(", ").join(
                                    Identifier(col, quote=False) for col in column_names
                                ),
                                vals=SQL(", ").join(SQL(v) for v in values),
                            )
                            .render("postgresql")
                        )
                        sql_content.append(insert_stmt)

                    total_rows += len(rows)
                    logger.info(f"Backed up {len(rows)} rows from table {table}")

                # Re-enable triggers
                sql_content.append("")
                sql_content.append(
                    SQL("ALTER TABLE {t} ENABLE TRIGGER ALL;")
                    .format(t=name)
                    .render("postgresql")
                )
                sql_content.append("")

            # Add footer
            sql_content.append("")
            sql_content.append("-- End of backup")
            sql_content.append(f"-- Total tables: {len(tables)}")
            sql_content.append(f"-- Total rows: {total_rows}")

            # Convert to bytes
            sql_bytes = "\n".join(sql_content).encode("utf-8")

            # Upload to Databricks volume using API
            upload_result = await self.volume_repo.upload_file_to_volume(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
                file_content=sql_bytes,
            )

            if not upload_result["success"]:
                return upload_result

            logger.info(
                f"PostgreSQL SQL backup uploaded successfully to volume: {catalog}.{schema}.{volume_name}/{backup_filename}"
            )

            return {
                "success": True,
                "backup_path": upload_result["path"],
                "backup_size": len(sql_bytes),
                "database_type": "postgres",
                "table_count": len(tables),
                "total_rows": total_rows,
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

        Returns:
            Backup creation result
        """
        import tempfile

        try:
            # Create a temporary SQLite database
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp_file:
                tmp_path = tmp_file.name

            # Connect to SQLite database
            conn = sqlite3.connect(tmp_path)
            cursor = conn.cursor()

            # Get all tables from PostgreSQL
            result = await session.execute(
                text(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
                )
            )
            pg_tables = [row[0] for row in result.fetchall()]
            # Every table's columns in one catalogue read, not one per table.
            columns_by_table = await _public_column_rows(session)

            total_rows = 0

            for table_name in pg_tables:
                # Validate table name from pg_tables (defense-in-depth)
                self._validate_identifier(table_name, "table name")

                columns = columns_by_table.get(table_name, [])

                # Create SQLite table (table_name validated above)
                create_table_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ("
                col_definitions = []

                for col_name, col_type, is_nullable in columns:
                    # Map PostgreSQL types to SQLite types
                    sqlite_type = "TEXT"  # Default to TEXT
                    if "int" in col_type.lower() or "serial" in col_type.lower():
                        sqlite_type = "INTEGER"
                    elif (
                        "numeric" in col_type.lower()
                        or "decimal" in col_type.lower()
                        or "float" in col_type.lower()
                        or "double" in col_type.lower()
                    ):
                        sqlite_type = "REAL"
                    elif "bool" in col_type.lower():
                        sqlite_type = "INTEGER"  # SQLite uses 0/1 for boolean
                    elif (
                        "timestamp" in col_type.lower()
                        or "date" in col_type.lower()
                        or "time" in col_type.lower()
                    ):
                        sqlite_type = "TEXT"  # Store dates as ISO format text
                    elif "json" in col_type.lower():
                        sqlite_type = "TEXT"  # Store JSON as text

                    null_constraint = "" if is_nullable == "YES" else " NOT NULL"

                    # Handle primary key
                    if col_name == "id" and "int" in col_type.lower():
                        col_definitions.append(
                            f"{col_name} {sqlite_type} PRIMARY KEY{null_constraint}"
                        )
                    else:
                        col_definitions.append(
                            f"{col_name} {sqlite_type}{null_constraint}"
                        )

                create_table_sql += ", ".join(col_definitions) + ")"
                cursor.execute(create_table_sql)

                # Get data from PostgreSQL
                result = await session.execute(
                    text(
                        SQL("SELECT * FROM {t}")
                        .format(t=Identifier(table_name, quote=False))
                        .render("postgresql")
                    )
                )
                rows = result.fetchall()

                if rows:
                    # Prepare column names for insertion
                    col_names = [col[0] for col in columns]
                    for col_name in col_names:
                        self._validate_identifier(col_name, "column name")
                    insert_sql = _sqlite_insert(table_name, col_names)

                    # Convert every row, then insert them in one executemany.
                    cursor.executemany(
                        insert_sql, [sqlite_row_values(row) for row in rows]
                    )

                    total_rows += len(rows)
                    logger.info(
                        f"Converted {len(rows)} rows from PostgreSQL table {table_name} to SQLite"
                    )

            # Commit and close SQLite connection
            conn.commit()
            conn.close()

            # Read the SQLite database file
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
                "table_count": len(pg_tables),
                "total_rows": total_rows,
                "catalog": catalog,
                "schema": schema,
                "volume": volume_name,
                "filename": backup_filename,
            }

        except Exception as e:
            logger.error(f"Error creating SQLite backup from PostgreSQL: {e}")
            # Clean up temp file if it exists
            if "tmp_path" in locals() and await _path_exists(tmp_path):
                os.unlink(tmp_path)
            return {"success": False, "error": str(e)}

    def _copy_backup_table(
        self,
        backup_cursor: sqlite3.Cursor,
        target_cursor: sqlite3.Cursor,
        table_name: str,
        current_admin_info: Optional[Mapping[str, object]],
    ) -> None:
        """Replace ``table_name`` in the target with the backup's rows.

        The users table keeps the current admin's UUID (and system-admin flag),
        so restoring a backup does not lock the admin out. Raises on failure;
        the caller logs it and goes on with the next table.
        """
        # Validate table name from backup file (untrusted source),
        # then quote it: a table name cannot be a bound parameter.
        self._validate_identifier(table_name, "table name")
        table_sql = Identifier(table_name, quote=True)

        # Get column names from backup table
        table_info_sql = SQL("PRAGMA table_info({t})").format(t=table_sql)
        backup_cursor.execute(table_info_sql.render("sqlite"))
        columns_info = backup_cursor.fetchall()
        column_names = self._column_names(columns_info)

        # Clear existing data in target table
        clear_sql = SQL("DELETE FROM {t}").format(t=table_sql)
        target_cursor.execute(clear_sql.render("sqlite"))
        logger.info(f"[IMPORT]   Cleared {table_name} table")

        # Get all data from backup table
        select_sql = SQL("SELECT * FROM {t}").format(t=table_sql)
        backup_cursor.execute(select_sql.render("sqlite"))
        rows = backup_cursor.fetchall()

        if rows:
            # Special handling for users table to preserve admin UUID
            if table_name == "users" and current_admin_info:
                logger.info(
                    "[IMPORT]   Processing users table with admin UUID preservation"
                )

                # Insert rows, but update admin user's UUID
                insert_sql = _sqlite_insert(table_name, column_names)

                admin_email = current_admin_info["email"]
                admin_uuid = current_admin_info["id"]
                prepared_rows: List[List[object]] = []

                for row in rows:
                    row_list = list(row)

                    # Find email column index
                    email_idx = column_names.index("email")

                    # If this is the admin user, replace their UUID
                    if row_list[email_idx] == admin_email:
                        id_idx = column_names.index("id")
                        old_uuid = row_list[id_idx]
                        row_list[id_idx] = admin_uuid

                        # Ensure is_system_admin is set to 1
                        if "is_system_admin" in column_names:
                            admin_idx = column_names.index("is_system_admin")
                            row_list[admin_idx] = 1

                        logger.info(
                            f"[IMPORT]   Preserving admin UUID: {old_uuid} -> {admin_uuid} for {admin_email}"
                        )

                    prepared_rows.append(row_list)
                target_cursor.executemany(insert_sql, prepared_rows)
            else:
                # Regular table - insert all rows
                insert_sql = _sqlite_insert(table_name, column_names)
                target_cursor.executemany(insert_sql, rows)

            logger.info(f"[IMPORT]   Imported {len(rows)} rows into {table_name}")
        else:
            logger.info(f"[IMPORT]   Table {table_name} is empty")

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

            # Validate it's a valid SQLite database
            # We'll write to a temp file first to validate
            import tempfile

            with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as tmp_file:
                tmp_file.write(backup_content)
                tmp_path = tmp_file.name

            try:
                # Validate the backup
                conn = sqlite3.connect(tmp_path)
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' LIMIT 1"
                )
                cursor.fetchone()
                conn.close()
            except Exception as e:
                os.unlink(tmp_path)
                return {"success": False, "error": f"Invalid SQLite database file: {e}"}

            # Create safety backup if requested and current database exists
            if create_safety_backup and await _path_exists(target_path):
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

                current_db = await asyncio.to_thread(Path(target_path).read_bytes)

                # Upload safety backup to volume
                safety_filename = f"safety_backup_{timestamp}.db"
                await self.volume_repo.upload_file_to_volume(
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    file_name=safety_filename,
                    file_content=current_db,
                )
                logger.info(f"Created safety backup in volume: {safety_filename}")

            # NEW APPROACH: Table-by-table copy instead of file replacement
            # This avoids breaking existing database connections (disk I/O errors)

            # STEP 1: Get current admin user info
            current_admin_info = None
            if await _path_exists(target_path):
                try:
                    current_conn = sqlite3.connect(target_path)
                    current_cursor = current_conn.cursor()

                    # Get current system admin user
                    current_cursor.execute("""
                        SELECT id, email, username, is_system_admin
                        FROM users
                        WHERE is_system_admin = 1
                        LIMIT 1
                    """)
                    result = current_cursor.fetchone()

                    if result:
                        current_admin_info = {
                            "id": result[0],
                            "email": result[1],
                            "username": result[2],
                            "is_system_admin": result[3],
                        }
                        logger.info(
                            f"[IMPORT] Found current admin: {current_admin_info['email']} with UUID: {current_admin_info['id']}"
                        )

                    current_conn.close()
                except Exception as e:
                    logger.warning(f"[IMPORT] Could not read current admin info: {e}")

            # STEP 2: Connect to both databases
            try:
                # Connect to backup database (source)
                backup_conn = sqlite3.connect(tmp_path)
                backup_cursor = backup_conn.cursor()

                # Connect to target database (destination)
                target_conn = sqlite3.connect(target_path)
                target_cursor = target_conn.cursor()

                # STEP 3: Get list of tables from backup
                backup_cursor.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
                tables = [row[0] for row in backup_cursor.fetchall()]
                logger.info(f"[IMPORT] Found {len(tables)} tables to import: {tables}")

                # Tables to skip (system tables)
                skip_tables = {"alembic_version"}  # Don't import migration version

                # STEP 4: Copy each table
                imported_tables = []
                for table_name in tables:
                    if table_name in skip_tables:
                        logger.info(f"[IMPORT] Skipping system table: {table_name}")
                        continue

                    logger.info(f"[IMPORT] Importing table: {table_name}")

                    try:
                        self._copy_backup_table(
                            backup_cursor, target_cursor, table_name, current_admin_info
                        )
                        imported_tables.append(table_name)

                    except Exception as table_error:
                        logger.error(
                            f"[IMPORT] Error importing table {table_name}: {table_error}"
                        )
                        import traceback

                        logger.error(f"[IMPORT] Traceback: {traceback.format_exc()}")
                        # Continue with other tables

                # STEP 5: Commit all changes
                target_conn.commit()
                logger.info(
                    f"[IMPORT] Successfully committed changes for {len(imported_tables)} tables"
                )

                # STEP 6: Close connections
                backup_conn.close()
                target_conn.close()

                logger.info("[IMPORT] ✓ Import completed successfully")

            except Exception as import_error:
                logger.error(
                    f"[IMPORT] Error during table-by-table import: {import_error}"
                )
                import traceback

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
        try:
            # Use provided session or stored session
            db_session = session if session else self.session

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

            # Check if it's SQL or JSON format
            if backup_filename.endswith(".sql"):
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
                    "restored_from": f"{catalog}.{schema}.{volume_name}/{backup_filename}",
                    "database_type": "postgres",
                    "restored_tables": list(restored_names),
                    "total_rows": total_rows,
                }

            else:
                # Handle JSON format (legacy)
                backup_data = json.loads(backup_content)

                if backup_data.get("database_type") != "postgres":
                    return {
                        "success": False,
                        "error": "Backup file is not a PostgreSQL backup",
                    }

                # Clear existing data and restore
                restored_tables: List[str] = []
                for table_name, rows in backup_data["tables"].items():
                    # Validate table name from backup JSON (untrusted source)
                    self._validate_identifier(table_name, "table name")

                    # Clear table
                    await db_session.execute(
                        text(
                            SQL("TRUNCATE TABLE {t} CASCADE")
                            .format(t=Identifier(table_name, quote=False))
                            .render("postgresql")
                        )
                    )

                    # Insert rows: one executemany per column set, not one per row.
                    by_columns: Dict[Tuple[str, ...], List[Dict[str, object]]] = {}
                    for row_data in rows:
                        # Validate all column names from backup JSON (untrusted source)
                        for col_name in row_data.keys():
                            self._validate_identifier(col_name, "column name")
                        by_columns.setdefault(tuple(row_data.keys()), []).append(
                            row_data
                        )
                    for keys, group in by_columns.items():
                        insert_query = (
                            SQL("INSERT INTO {t} ({cols}) VALUES ({vals})")
                            .format(
                                t=Identifier(table_name, quote=False),
                                cols=SQL(", ").join(
                                    Identifier(k, quote=False) for k in keys
                                ),
                                vals=SQL(", ").join(
                                    SQL(":") + Identifier(k, quote=False) for k in keys
                                ),
                            )
                            .render("postgresql")
                        )
                        await db_session.execute(text(insert_query), group)

                    restored_tables.append(f"{table_name} ({len(rows)} rows)")
                    logger.info(f"Restored {len(rows)} rows to table {table_name}")

                await db_session.commit()

                return {
                    "success": True,
                    "restored_from": f"{catalog}.{schema}.{volume_name}/{backup_filename}",
                    "database_type": "postgres",
                    "restored_tables": restored_tables,
                }

        except Exception as e:
            logger.error(f"Error restoring PostgreSQL backup: {e}")
            await db_session.rollback()
            return {"success": False, "error": str(e)}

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

    async def _postgres_database_info(
        self, db_session: AsyncSession
    ) -> Dict[str, object]:
        """Table counts, size and recent memory backends of a PostgreSQL session."""
        # Detect whether this is a Lakebase session (kasal schema)
        # by checking if the kasal schema exists
        schema_check = await db_session.execute(
            text(
                "SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'kasal'"
            )
        )
        has_kasal_schema = schema_check.scalar() is not None
        target_schema = "kasal" if has_kasal_schema else "public"

        # Get all tables from the target schema
        result = await db_session.execute(
            text("SELECT tablename FROM pg_tables WHERE schemaname = :schema"),
            {"schema": target_schema},
        )
        tables = [row[0] for row in result.fetchall()]

        # Get row counts for each table
        table_info = {}
        for table in tables:
            self._validate_identifier(table, "table name")
            result = await db_session.execute(
                text(
                    SQL("SELECT COUNT(*) FROM {t}")
                    .format(t=Identifier(target_schema, table, quote=False))
                    .render("postgresql")
                )
            )
            count = result.scalar()
            table_info[table] = count

        # Get database size
        result = await db_session.execute(
            text("SELECT pg_database_size(current_database())")
        )
        db_size = result.scalar()

        # Get memory backends if table exists
        memory_backends = []
        if "memory_backends" in table_info:
            result = await db_session.execute(
                text(
                    SQL("""
                    SELECT id, name, backend_type, is_default, created_at, group_id
                    FROM {t}
                    ORDER BY created_at DESC
                    LIMIT 5
                """)
                    .format(t=Identifier(target_schema, "memory_backends", quote=False))
                    .render("postgresql")
                )
            )
            for row in result.fetchall():
                memory_backends.append(
                    {
                        "id": row[0],
                        "name": row[1],
                        "backend_type": row[2],
                        "is_default": bool(row[3]),
                        "created_at": str(row[4]) if row[4] else None,
                        "group_id": row[5] if len(row) > 5 else None,
                    }
                )

        return {
            "success": True,
            "database_type": "postgres",
            "size": db_size,
            "tables": table_info,
            "total_tables": len(tables),
            "memory_backends": memory_backends,
        }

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
            # Determine database type based on parameters
            # Priority: explicit db_path (SQLite) > explicit session (PostgreSQL/Lakebase) > own session
            logger.debug(
                f"[DB INFO] get_database_info called with db_path={db_path}, session={session is not None}"
            )

            if db_path is not None:
                # Explicit SQLite path provided
                db_type = "sqlite"
                logger.debug(
                    f"[DB INFO] Using SQLite (explicit db_path provided: {db_path})"
                )
            elif session is not None:
                # Explicit session provided - assume PostgreSQL/Lakebase
                db_type = "postgres"
                logger.debug(
                    "[DB INFO] Using PostgreSQL/Lakebase (explicit session provided)"
                )
            else:
                # No explicit parameters - ask this repository's own session
                db_type = self.get_database_type(self.session)
                logger.debug(f"[DB INFO] Using database type of the session: {db_type}")

            # Use provided session or stored session for PostgreSQL/Lakebase
            db_session = session if session else self.session
            logger.debug(
                f"[DB INFO] Final db_type={db_type}, db_session={db_session is not None}"
            )

            if db_type == "sqlite":
                # If db_path is None, try to get it from settings
                if db_path is None:
                    from src.config.settings import settings

                    db_path = settings.SQLITE_DB_PATH
                    if not db_path:
                        db_path = "./app.db"  # Fallback default

                    # Ensure absolute path
                    db_path = await asyncio.to_thread(os.path.abspath, db_path)

                    logger.info(
                        f"[DB INFO] db_path was None, using settings: {db_path}"
                    )

                if not db_path or not await _path_exists(db_path):
                    return {
                        "success": False,
                        "error": f"Database file not found at {db_path}",
                    }

                file_stats = os.stat(db_path)

                # Get database content info
                conn = sqlite3.connect(db_path)
                cursor = conn.cursor()

                # Get all tables
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
                tables = [row[0] for row in cursor.fetchall()]

                # Get row counts for each table
                table_info = {}
                for table in tables:
                    self._validate_identifier(table, "table name")
                    count_sql = (
                        SQL("SELECT COUNT(*) FROM {t}")
                        .format(t=Identifier(table, quote=True))
                        .render("sqlite")
                    )
                    cursor.execute(count_sql)
                    count = cursor.fetchone()[0]
                    table_info[table] = count

                # Get memory backends if table exists
                memory_backends = []
                if "memory_backends" in table_info:
                    cursor.execute("""
                        SELECT id, name, backend_type, is_default, created_at, group_id
                        FROM memory_backends
                        ORDER BY created_at DESC
                        LIMIT 5
                    """)
                    for row in cursor.fetchall():
                        memory_backends.append(
                            {
                                "id": row[0],
                                "name": row[1],
                                "backend_type": row[2],
                                "is_default": bool(row[3]),
                                "created_at": str(row[4]) if row[4] else None,
                                "group_id": row[5] if len(row) > 5 else None,
                            }
                        )

                conn.close()

                return {
                    "success": True,
                    "database_type": "sqlite",
                    "path": db_path,
                    "size": file_stats.st_size,
                    "created_at": datetime.fromtimestamp(file_stats.st_ctime),
                    "modified_at": datetime.fromtimestamp(file_stats.st_mtime),
                    "tables": table_info,
                    "total_tables": len(tables),
                    "memory_backends": memory_backends,
                }

            elif db_type == "postgres" and db_session:
                return await self._postgres_database_info(db_session)

            else:
                return {
                    "success": False,
                    "error": f"Unsupported database type: {db_type}",
                }

        except Exception as e:
            logger.error(f"Error getting database info: {e}")
            return {"success": False, "error": str(e)}
