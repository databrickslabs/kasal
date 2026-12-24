"""
Lakebase Migration Service for handling data migration from source databases to Lakebase.

This service extracts data migration logic from LakebaseService into a dedicated,
reusable component following the repository pattern and service architecture.
"""

import contextlib
import json
import logging
import time
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.models.base import Base
from src.services.base import BaseService
from src.utils.databricks_app import database_schema
from src.utils.sql_compose import SQL, Composable, Identifier, Literal
from src.utils.sql_identifiers import validate_identifier as _validate_identifier

logger = logging.getLogger(__name__)


def _quoted_identifiers(names: List[str]) -> Composable:
    """``"a", "b"`` for an INSERT column list, each name validated first: they
    come from the source DB's result keys and double as bind names."""
    return SQL(", ").join(
        Identifier(_validate_identifier(n, "column name"), quote=True) for n in names
    )


def _multi_row_insert(
    table: str,
    column_list: Composable,
    insert_columns: List[str],
    batch: Sequence[Mapping[str, object]],
) -> Tuple[str, Dict[str, object]]:
    """One multi-row INSERT for ``batch``, with a unique bind name per value.

    ``insert_columns`` and ``column_list`` are validated by the caller. Returns the
    statement text and the bound parameters.
    """
    value_clauses: List[Composable] = []
    params: Dict[str, object] = {}
    for row_idx, row_dict in enumerate(batch):
        row_placeholders: List[Composable] = []
        for col in insert_columns:
            param_name = f"{col}_{row_idx}"
            row_placeholders.append(SQL(":") + Identifier(param_name, quote=False))
            params[param_name] = row_dict.get(col)
        value_clauses.append(SQL("(") + SQL(", ").join(row_placeholders) + SQL(")"))
    sql = (
        SQL("INSERT INTO {t} ({cols}) VALUES {rows}")
        .format(
            t=Identifier(table, quote=True),
            cols=column_list,
            rows=SQL(", ").join(value_clauses),
        )
        .render("postgresql")
    )
    return sql, params


class LakebaseMigrationService(BaseService):
    """Service for migrating data from source databases to Lakebase instances."""

    def __init__(
        self,
        source_engine: Optional[Union[Engine, Connection]] = None,
        lakebase_engine: Optional[Union[Engine, AsyncEngine]] = None,
        source_session: Optional[AsyncSession] = None,
    ):
        """
        Initialize migration service.

        Args:
            source_engine: SQLAlchemy engine for source database (sync)
            lakebase_engine: SQLAlchemy engine for Lakebase database (sync or async)
            source_session: Optional async session for source database
        """
        self.source_engine = source_engine
        self.lakebase_engine = lakebase_engine
        self.source_session = source_session

        # Type conversion mappings for PostgreSQL compatibility
        self.json_columns_by_table = {
            "executionhistory": ["inputs", "result", "partial_results"],
            "llmlog": ["extra_data"],
            "tools": ["config"],
            "agents": ["tools", "tool_configs", "embedder_config", "knowledge_sources"],
            "crews": ["agent_ids", "task_ids", "nodes", "edges"],
            "schema": [
                "schema_definition",
                "field_descriptions",
                "keywords",
                "tools",
                "example_data",
            ],
            "tasks": [
                "tools",
                "tool_configs",
                "context",
                "config",
                "output",
                "callback_config",
            ],
            "memory_backend": ["databricks_config", "custom_config"],
            "flow": ["nodes", "edges", "flow_config"],
            "flow_execution": ["config", "result"],
            "schedule": ["agents_yaml", "tasks_yaml", "inputs"],
            "mcp_server": ["additional_config"],
            "documentation_embedding": ["doc_metadata"],
            "billing": [
                "billing_metadata",
                "model_breakdown",
                "notification_emails",
                "alert_metadata",
            ],
            "chat_history": ["generation_result"],
            "database_config": ["value"],
            "execution_trace": ["output", "trace_metadata"],
            "error_trace": ["error_metadata"],
        }

        self.boolean_columns_by_table = {
            "agents": [
                "verbose",
                "allow_delegation",
                "cache",
                "memory",
                "allow_code_execution",
                "use_system_prompt",
                "respect_context_window",
            ],
            "billing_alerts": ["is_active"],
            "crews": [],
            "executionhistory": ["planning", "is_stopping"],
            "flows": ["is_active"],
            "flow_executions": [],
            "groups": ["auto_created"],
            "group_users": ["auto_created"],
            "initializationstatus": [],
            "llmlog": [],
            "mcp_servers": ["enabled"],
            "mcp_settings": ["enabled"],
            "memory_backends": ["enabled"],
            "modelconfig": ["extended_thinking", "enabled"],
            "prompttemplate": ["is_active"],
            "schedule": ["enabled"],
            "tasks": ["async_execution", "markdown", "human_input"],
            "tools": ["enabled"],
            "users": ["is_system_admin", "is_personal_workspace_manager"],
        }

        self.datetime_columns_by_table = {
            "agents": ["created_at", "updated_at"],
            "apikey": ["created_at", "updated_at"],
            "billing_alerts": ["created_at", "updated_at", "triggered_at"],
            "billing_periods": [
                "period_start",
                "period_end",
                "created_at",
                "updated_at",
            ],
            "chat_history": ["timestamp"],
            "crews": ["created_at", "updated_at"],
            "database_configs": ["created_at", "updated_at"],
            "databricksconfig": ["created_at", "updated_at"],
            "documentation_embeddings": ["created_at", "updated_at"],
            "engineconfig": ["created_at", "updated_at"],
            "errortrace": ["created_at"],
            "execution_logs": ["timestamp"],
            "execution_trace": ["created_at"],
            "executionhistory": ["created_at", "updated_at", "start_time", "end_time"],
            "flows": ["created_at", "updated_at"],
            "flow_executions": ["started_at", "completed_at", "created_at"],
            "flow_node_executions": ["started_at", "completed_at", "created_at"],
            "groups": ["created_at", "updated_at"],
            "group_tools": ["created_at"],
            "group_users": ["joined_at", "created_at", "updated_at"],
            "initializationstatus": ["created_at", "updated_at"],
            "llmlog": ["created_at"],
            "llm_usage_billing": [
                "period_start",
                "period_end",
                "created_at",
                "updated_at",
            ],
            "mcp_servers": ["created_at", "updated_at"],
            "mcp_settings": ["created_at", "updated_at"],
            "memory_backends": ["created_at", "updated_at"],
            "modelconfig": ["created_at", "updated_at"],
            "prompttemplate": ["created_at", "updated_at"],
            "refresh_tokens": ["created_at", "expires_at"],
            "schedule": ["created_at", "updated_at", "last_run", "next_run"],
            "schema": ["created_at", "updated_at"],
            "tasks": ["created_at", "updated_at"],
            "taskstatus": ["created_at", "updated_at"],
            "tools": ["created_at", "updated_at"],
            "users": ["created_at", "updated_at", "last_login"],
        }

        # Table dependency ordering for foreign key constraint compliance
        self.dependency_order = [
            "users",
            "groups",
            "modelconfig",
            "prompttemplate",
            "tools",
            "schema",
            "databricksconfig",
            "engineconfig",
            "memory_backends",
            "mcp_servers",
            "mcp_settings",
            "agents",
            "tasks",
            "crews",
            "flows",
            "schedule",
            "apikey",
            "group_users",
            "group_tools",
            "executionhistory",
            "llmlog",
            "chat_history",
            "execution_logs",
            "errortrace",
            "execution_trace",
            "taskstatus",
            "flow_executions",
            "flow_node_executions",
            "billing_periods",
            "billing_alerts",
            "llm_usage_billing",
            "documentation_embeddings",
            "database_configs",
            "initializationstatus",
            "refresh_tokens",
        ]

        # FK filters: tables whose rows may reference deleted parents.
        # SQLite doesn't enforce FK constraints by default, so orphaned child
        # rows accumulate.  PostgreSQL (Lakebase) *does* enforce them, causing
        # migration failures.  For each table we list the WHERE clause that
        # filters out orphans.
        self.fk_existence_filters: Dict[str, str] = {
            "execution_trace": ('job_id IN (SELECT job_id FROM "executionhistory")'),
            "taskstatus": ('job_id IN (SELECT job_id FROM "executionhistory")'),
            "llm_usage_billing": (
                'execution_id IN (SELECT job_id FROM "executionhistory")'
            ),
            "hitl_approvals": (
                'execution_id IN (SELECT job_id FROM "executionhistory")'
            ),
        }

    async def get_table_list_async(
        self, session: AsyncSession, is_sqlite: bool
    ) -> List[str]:
        """
        Get list of tables from source database using async session.

        Args:
            session: Async database session
            is_sqlite: True if source is SQLite, False if PostgreSQL

        Returns:
            List of table names
        """
        try:
            if is_sqlite:
                result = await session.execute(
                    text(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'alembic_%';"
                    )
                )
                tables = [row[0] for row in result]
            else:
                # For PostgreSQL source, check both kasal and public schemas
                result = await session.execute(text("""
                        SELECT tablename FROM pg_tables
                        WHERE schemaname IN (:schema, 'public')
                        AND tablename NOT LIKE 'alembic_%'
                    """).bindparams(schema=database_schema()))
                tables = [row[0] for row in result]

            logger.info(f"Found {len(tables)} tables in source database")
            return tables

        except Exception as e:
            logger.error(f"Error getting table list: {e}")
            raise

    def get_table_list_sync(self, engine: Engine, is_sqlite: bool) -> List[str]:
        """
        Get list of tables from source database using sync engine.

        Args:
            engine: SQLAlchemy engine (sync)
            is_sqlite: True if source is SQLite, False if PostgreSQL

        Returns:
            List of table names
        """
        try:
            if is_sqlite:
                with engine.connect() as conn:
                    result = conn.execute(
                        text(
                            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
                        )
                    )
                    tables = [
                        row[0] for row in result if not row[0].startswith("sqlite_")
                    ]
            else:
                with engine.begin() as conn:
                    result = conn.execute(
                        text(
                            "SELECT tablename FROM pg_tables WHERE schemaname IN (:schema, 'public') ORDER BY tablename"
                        ).bindparams(schema=database_schema())
                    )
                    tables = [row[0] for row in result]

            logger.info(f"Found {len(tables)} tables in source database")
            return tables

        except Exception as e:
            logger.error(f"Error getting table list: {e}")
            raise

    def get_sorted_tables(self, tables: List[str]) -> List[str]:
        """
        Sort tables by dependency order to avoid foreign key violations.

        Tables that are referenced by others should be migrated first.

        Args:
            tables: List of table names

        Returns:
            Sorted list of table names
        """
        sorted_tables = []

        # Add tables in dependency order
        for table in self.dependency_order:
            if table in tables:
                sorted_tables.append(table)

        # Add any remaining tables not in dependency list
        for table in tables:
            if table not in sorted_tables:
                sorted_tables.append(table)

        logger.debug(f"Sorted {len(tables)} tables by dependency order")
        return sorted_tables

    def get_migration_waves(self, tables: List[str]) -> List[List[str]]:
        """Group tables into parallel migration waves based on FK dependencies.

        Tables in the same wave have no FK dependencies on each other,
        so their data can be migrated concurrently without FK violations.

        Args:
            tables: List of table names to migrate (already sorted)

        Returns:
            List of waves, where each wave is a list of table names
        """
        metadata_tables = {t.name: t for t in Base.metadata.sorted_tables}

        # Build dependency map using FK constraints from metadata
        deps: Dict[str, set] = {}
        for name in tables:
            fk_deps: set = set()
            if name in metadata_tables:
                for fk in metadata_tables[name].foreign_keys:
                    ref_table = fk.column.table.name
                    if ref_table != name and ref_table in tables:
                        fk_deps.add(ref_table)
            deps[name] = fk_deps

        waves: List[List[str]] = []
        assigned: set = set()

        while len(assigned) < len(deps):
            wave = [
                n for n, d in deps.items() if n not in assigned and d.issubset(assigned)
            ]
            if not wave:
                # Circular deps — force remaining into final wave
                wave = [n for n in deps if n not in assigned]
            waves.append(wave)
            assigned.update(wave)

        logger.info(f"Grouped {len(tables)} tables into {len(waves)} migration waves")
        return waves

    def convert_row_types(
        self, row_dict: Dict[str, Any], table_name: str, columns: List[str]
    ) -> Dict[str, Any]:
        """
        Convert row data types for PostgreSQL compatibility.

        Handles JSON serialization, datetime parsing, and boolean conversion.

        Args:
            row_dict: Dictionary of column name to value
            table_name: Name of the table being migrated
            columns: List of column names

        Returns:
            Dictionary with converted types
        """
        json_cols = self.json_columns_by_table.get(table_name, [])
        bool_cols = self.boolean_columns_by_table.get(table_name, [])
        dt_cols = self.datetime_columns_by_table.get(table_name, [])

        converted_dict: Dict[str, Any] = {}

        for col in columns:
            value = row_dict.get(col)

            # Handle datetime columns
            if col in dt_cols and value is not None:
                if isinstance(value, str):
                    try:
                        # Try parsing the datetime string
                        converted_dict[col] = datetime.fromisoformat(
                            value.replace("Z", "+00:00")
                        )
                    except (ValueError, AttributeError):
                        # If it fails, try a simpler format
                        try:
                            converted_dict[col] = datetime.strptime(
                                value.split(".")[0], "%Y-%m-%d %H:%M:%S"
                            )
                        except Exception:
                            converted_dict[col] = value  # Keep as-is if parsing fails
                else:
                    converted_dict[col] = value

            # Handle boolean columns (SQLite stores as 0/1 integers)
            elif col in bool_cols and value is not None:
                if isinstance(value, int):
                    converted_dict[col] = bool(value)  # Convert 0/1 to False/True
                else:
                    converted_dict[col] = value

            # Handle JSON columns
            elif col in json_cols:
                if isinstance(value, (dict, list)):
                    # Serialize dict/list to JSON string
                    converted_dict[col] = json.dumps(value)
                elif isinstance(value, str):
                    # Check if it's already valid JSON
                    try:
                        json.loads(value)  # If this succeeds, it's valid JSON
                        converted_dict[col] = value
                    except (json.JSONDecodeError, TypeError):
                        # Plain string, wrap it as JSON string
                        converted_dict[col] = json.dumps(value)
                elif value is None:
                    converted_dict[col] = None
                else:
                    # For other types, wrap them to make valid JSON
                    converted_dict[col] = json.dumps(value)

            # Handle other columns
            else:
                if isinstance(value, (dict, list)):
                    # If it's dict/list but not a JSON column, still serialize it
                    converted_dict[col] = json.dumps(value)
                else:
                    # Keep other types as-is
                    converted_dict[col] = value

        return converted_dict

    async def migrate_table_data_async(
        self,
        table_name: str,
        source_session: AsyncSession,
        lakebase_session: AsyncSession,
    ) -> Tuple[int, Optional[str]]:
        """
        Migrate data for a single table using async sessions.

        Args:
            table_name: Name of the table to migrate
            source_session: Async session for source database
            lakebase_session: Async session for Lakebase database

        Returns:
            Tuple of (row_count, error_message)
            error_message is None if successful
        """
        try:
            # Special handling for documentation_embeddings table
            if table_name == "documentation_embeddings":
                # Skip the embedding column
                async with source_session.begin():
                    result = await source_session.execute(
                        text(
                            "SELECT id, source, title, content, doc_metadata, created_at, updated_at "
                            "FROM documentation_embeddings"
                        )
                    )
                    rows = result.fetchall()
                    columns = [
                        "id",
                        "source",
                        "title",
                        "content",
                        "doc_metadata",
                        "created_at",
                        "updated_at",
                    ]
            else:
                # Read data from source normally
                async with source_session.begin():
                    safe_table = _validate_identifier(table_name, "table name")
                    result = await source_session.execute(
                        text(
                            SQL("SELECT * FROM {t}")
                            .format(t=Identifier(safe_table, quote=False))
                            .render("postgresql")
                        )
                    )
                    rows = result.fetchall()
                    columns = list(result.keys())

            if not rows:
                logger.info(f"  ↳ Table {table_name} is empty (0 rows)")
                return 0, None

            # Only migrate columns that ALSO exist in the Lakebase target table.
            # The source (legacy SQLite) may carry columns since dropped from the
            # model — e.g. the unified-memory refactor removed memory_backends.
            # enable_short_term / enable_long_term / enable_entity /
            # enable_relationship_retrieval. Inserting those into the new table
            # fails with: column "enable_short_term" ... does not exist.
            insert_columns = list(columns)
            async with lakebase_session.begin():
                target_cols_result = await lakebase_session.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_name = :t"
                    ),
                    {"t": table_name},
                )
                target_columns = {r[0] for r in target_cols_result.fetchall()}
            if target_columns:
                dropped = [c for c in columns if c not in target_columns]
                if dropped:
                    logger.warning(
                        f"  ↳ {table_name}: skipping column(s) absent in Lakebase target "
                        f"(legacy/removed): {dropped}"
                    )
                insert_columns = [c for c in columns if c in target_columns]

            # Validated before the target table is cleared (see _quoted_identifiers).
            col_names = _quoted_identifiers(insert_columns)

            # Clear existing data in Lakebase to avoid duplicates
            async with lakebase_session.begin():
                safe_table = _validate_identifier(table_name, "table name")
                delete_sql = (
                    SQL("DELETE FROM {t}")
                    .format(t=Identifier(safe_table, quote=False))
                    .render("postgresql")
                )
                await lakebase_session.execute(text(delete_sql))
                logger.debug(f"  ↳ Cleared existing data from {table_name} in Lakebase")

            # Insert into Lakebase
            async with lakebase_session.begin():
                # Build insert statement - escape column names for PostgreSQL.
                # Only target-present columns (see insert_columns above).
                placeholders = SQL(", ").join(
                    SQL(":") + Identifier(col, quote=False) for col in insert_columns
                )
                insert_sql = (
                    SQL("INSERT INTO {t} ({cols}) VALUES ({vals})")
                    .format(
                        t=Identifier(safe_table, quote=False),
                        cols=col_names,
                        vals=placeholders,
                    )
                    .render("postgresql")
                )

                # Convert every row (types), then send them as ONE executemany
                # instead of one round trip per row.
                param_rows = []
                for row in rows:
                    # Build the full source row (indices match `columns`), convert
                    # types, then pass only the params the target INSERT expects.
                    row_dict = {}
                    for idx, col in enumerate(columns):
                        row_dict[col] = row[idx]

                    converted_row = self.convert_row_types(
                        row_dict, table_name, columns
                    )
                    param_rows.append(
                        {col: converted_row[col] for col in insert_columns}
                    )
                if param_rows:
                    await lakebase_session.execute(text(insert_sql), param_rows)

            logger.info(f"  ✓ Migrated {len(rows)} rows from {table_name}")
            return len(rows), None

        except Exception as e:
            error_msg = f"{type(e).__name__}: {str(e)}"
            logger.error(f"❌ Error migrating table {table_name}: {error_msg}")
            return 0, error_msg

    def migrate_table_data_sync(
        self,
        table_name: str,
        source_engine: Engine,
        lakebase_engine: Engine,
        is_sqlite: bool,
    ) -> Tuple[int, Optional[str]]:
        """
        Migrate data for a single table using sync engines.

        This method is designed for streaming contexts where async can cause
        greenlet issues with certain drivers.

        Args:
            table_name: Name of the table to migrate
            source_engine: Sync engine for source database
            lakebase_engine: Sync engine for Lakebase database
            is_sqlite: True if source is SQLite, False if PostgreSQL

        Returns:
            Tuple of (row_count, error_message)
            error_message is None if successful
        """
        t0 = time.monotonic()
        logger.info(f"[migrate] START {table_name}")
        try:
            # Special handling for documentation_embeddings table
            # Skip the embedding column which doesn't exist in the Lakebase target
            if table_name == "documentation_embeddings":
                safe_table = _validate_identifier(table_name, "table name")
                _doc_embed_sql = (
                    "SELECT id, source, title, content, doc_metadata, "
                    "created_at, updated_at FROM documentation_embeddings"
                )
                if is_sqlite:
                    with source_engine.connect() as conn:
                        result = conn.execute(text(_doc_embed_sql))
                        rows = result.fetchall()
                        columns = [
                            "id",
                            "source",
                            "title",
                            "content",
                            "doc_metadata",
                            "created_at",
                            "updated_at",
                        ]
                else:
                    with source_engine.begin() as conn:
                        result = conn.execute(text(_doc_embed_sql))
                        rows = result.fetchall()
                        columns = [
                            "id",
                            "source",
                            "title",
                            "content",
                            "doc_metadata",
                            "created_at",
                            "updated_at",
                        ]
            else:
                # Get data from source
                safe_table = _validate_identifier(table_name, "table name")
                # Add FK existence filter to skip orphaned child rows.
                # SQLite doesn't enforce FKs, so orphans accumulate; PostgreSQL
                # rejects them on INSERT.
                fk_filter = self.fk_existence_filters.get(table_name)
                # The FK filter is a constant from fk_existence_filters (Kasal text).
                where_clause = SQL(f" WHERE {fk_filter}") if fk_filter else SQL("")
                if fk_filter:
                    logger.info(f"  ↳ Applying FK filter for {table_name}: {fk_filter}")
                select_sql = (
                    SQL("SELECT * FROM {t}{where}")
                    .format(t=Identifier(safe_table, quote=True), where=where_clause)
                    .render("postgresql")
                )
                if is_sqlite:
                    with source_engine.connect() as conn:
                        result = conn.execute(text(select_sql))
                        rows = result.fetchall()
                        columns = list(result.keys())
                else:
                    with source_engine.begin() as conn:
                        result = conn.execute(text(select_sql))
                        rows = result.fetchall()
                        columns = list(result.keys())

            if not rows:
                elapsed = time.monotonic() - t0
                logger.info(
                    f"  ↳ Table {table_name} is empty (0 rows) [{elapsed:.2f}s]"
                )
                return 0, None

            logger.info(f"  ↳ Table {table_name}: {len(rows)} rows to migrate")

            json_columns = self.json_columns_by_table.get(table_name, [])
            datetime_columns = self.datetime_columns_by_table.get(table_name, [])
            boolean_columns = self.boolean_columns_by_table.get(table_name, [])

            # Convert all rows up-front
            converted_rows = []
            for row in rows:
                row_dict = dict(zip(columns, row))
                for col in columns:
                    value = row_dict[col]
                    if value is None:
                        continue
                    if col in json_columns:
                        if isinstance(value, str):
                            try:
                                json.loads(value)
                            except Exception:
                                row_dict[col] = json.dumps(value)
                        elif isinstance(value, (dict, list)):
                            row_dict[col] = json.dumps(value)
                    elif col in datetime_columns and isinstance(value, str):
                        # A value that is not ISO 8601 stays a string.
                        with contextlib.suppress(ValueError):
                            row_dict[col] = datetime.fromisoformat(
                                value.replace("Z", "+00:00")
                            )
                    elif col in boolean_columns and isinstance(value, int):
                        row_dict[col] = bool(value)
                converted_rows.append(row_dict)

            # Insert using multi-row VALUES to minimise round-trips.
            # pg8000's executemany sends one INSERT per row which is very slow
            # over SSL.  Building a single INSERT … VALUES (…),(…),… per batch
            # sends one statement for the whole batch — much faster.
            batch_size = 200
            total_inserted = 0
            with lakebase_engine.connect() as lakebase_conn:
                lakebase_conn.execute(text(f"SET search_path TO {database_schema()}"))
                lakebase_conn.commit()

                # Only insert columns that ALSO exist in the Lakebase target —
                # drop legacy/removed source columns (e.g. memory_backends.
                # enable_short_term/long_term/entity/relationship_retrieval,
                # dropped in the unified-memory refactor). Otherwise the INSERT
                # fails with: column "enable_short_term" ... does not exist.
                insert_columns = list(columns)
                try:
                    tcol = lakebase_conn.execute(
                        text(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema = :s AND table_name = :t"
                        ),
                        {"s": database_schema(), "t": table_name},
                    )
                    target_columns = {r[0] for r in tcol.fetchall()}
                    if target_columns:
                        dropped = [c for c in columns if c not in target_columns]
                        if dropped:
                            logger.warning(
                                f"  ↳ {table_name}: skipping column(s) absent in Lakebase "
                                f"target (legacy/removed): {dropped}"
                            )
                        insert_columns = [c for c in columns if c in target_columns]
                except Exception as col_err:
                    logger.warning(
                        f"  ↳ {table_name}: could not introspect target columns "
                        f"({col_err}); inserting all source columns"
                    )
                column_list = _quoted_identifiers(insert_columns)

                # Clear existing data to avoid duplicate key errors
                # (e.g. seed data inserted by a previous schema-only migration).
                # Try DELETE first; fall back to TRUNCATE CASCADE for FK deps.
                try:
                    lakebase_conn.execute(
                        text(
                            SQL("DELETE FROM {t}")
                            .format(t=Identifier(safe_table, quote=True))
                            .render("postgresql")
                        )
                    )
                    lakebase_conn.commit()
                except Exception:
                    lakebase_conn.rollback()
                    try:
                        lakebase_conn.execute(
                            text(f'TRUNCATE TABLE "{safe_table}" CASCADE')
                        )
                        lakebase_conn.commit()
                    except Exception as trunc_err:
                        lakebase_conn.rollback()
                        logger.warning(f"  ↳ Could not clear {table_name}: {trunc_err}")
                logger.debug(f"  ↳ Cleared existing data from {table_name}")

                for batch_start in range(0, len(converted_rows), batch_size):
                    batch = converted_rows[batch_start : batch_start + batch_size]

                    multi_insert_sql, params = _multi_row_insert(
                        safe_table, column_list, insert_columns, batch
                    )
                    lakebase_conn.execute(text(multi_insert_sql), params)
                    lakebase_conn.commit()
                    total_inserted += len(batch)
                    if len(converted_rows) > batch_size:
                        logger.info(
                            f"  ↳ {table_name}: {total_inserted}/{len(converted_rows)} rows inserted"
                        )

            elapsed = time.monotonic() - t0
            logger.info(
                f"  ✓ Migrated {len(rows)} rows from {table_name} [{elapsed:.2f}s]"
            )
            return len(rows), None

        except Exception as e:
            elapsed = time.monotonic() - t0
            error_msg = f"{type(e).__name__}: {str(e)}"
            logger.error(
                f"❌ Error migrating table {table_name} [{elapsed:.2f}s]: {error_msg}"
            )
            return 0, error_msg

    def reset_sequences_sync(
        self, lakebase_engine: Engine, migrated_tables: List[str]
    ) -> List[Tuple[str, bool, Optional[str]]]:
        """Reset PostgreSQL sequences after data migration.

        After bulk-inserting rows with explicit IDs from SQLite, PostgreSQL
        sequences are out of sync (they still start at 1). This resets each
        sequence to MAX(id) so new inserts get the correct next value.

        Args:
            lakebase_engine: Sync engine connected to Lakebase.
            migrated_tables: List of table names that were migrated.

        Returns:
            List of (table_name, success, error_or_None) tuples.
        """
        results: List[Tuple[str, bool, Optional[str]]] = []
        try:
            with lakebase_engine.connect() as conn:
                conn.execute(text(f"SET search_path TO {database_schema()}"))
                conn.commit()

                # Find all sequences owned by columns in the kasal schema
                seq_rows = conn.execute(
                    text(
                        "SELECT sequencename FROM pg_sequences " "WHERE schemaname = :s"
                    ).bindparams(s=database_schema())
                ).fetchall()

                if not seq_rows:
                    logger.info("No sequences found in kasal schema — nothing to reset")
                    return results

                for (seq_name,) in seq_rows:
                    try:
                        # Extract table name from sequence name (e.g. executionhistory_id_seq -> executionhistory)
                        # PostgreSQL naming convention: {table}_{column}_seq
                        parts = seq_name.rsplit("_", 2)
                        if len(parts) >= 3:
                            table_name = "_".join(parts[:-2])
                        else:
                            table_name = parts[0]

                        safe_seq = _validate_identifier(seq_name, "sequence")
                        safe_table = _validate_identifier(table_name, "table")

                        # Get max id; if table is empty setval to 1 with is_called=false
                        row = conn.execute(
                            text(
                                SQL("SELECT COALESCE(MAX(id), 0) FROM {t}")
                                .format(t=Identifier(safe_table, quote=True))
                                .render("postgresql")
                            )
                        ).scalar()
                        # The sequence's qualified name, as a regclass string literal.
                        seq_ref = Literal(f'"{database_schema()}"."{safe_seq}"')

                        if row and row > 0:
                            conn.execute(
                                text(
                                    SQL("SELECT setval({seq}, {n})")
                                    .format(seq=seq_ref, n=Literal(int(row)))
                                    .render("postgresql")
                                )
                            )
                            logger.info(f"  ✓ Reset sequence {seq_name} to {row}")
                        else:
                            conn.execute(
                                text(
                                    SQL("SELECT setval({seq}, 1, false)")
                                    .format(seq=seq_ref)
                                    .render("postgresql")
                                )
                            )
                            logger.info(
                                f"  ✓ Reset sequence {seq_name} to 1 (empty table)"
                            )
                        conn.commit()
                        results.append((seq_name, True, None))
                    except Exception as e:
                        logger.warning(f"  ⚠ Could not reset sequence {seq_name}: {e}")
                        results.append((seq_name, False, str(e)))
                        with contextlib.suppress(Exception):
                            conn.rollback()

        except Exception as e:
            logger.error(f"Error resetting sequences: {e}")

        return results
