"""The sync table copy behind ``LakebaseMigrationService.migrate_table_data_sync``.

Reads one table from the source database and replaces the Lakebase table's rows
with it: the source SELECT, the target-column intersection, the clear before
the copy, and the batched multi-row INSERT. The value normalisers for that
INSERT live here too, so the service keeps only the orchestration.
"""

import contextlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Mapping, Sequence, Tuple

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from src.utils.databricks_app import database_schema
from src.utils.sql_compose import SQL, Composable, Identifier
from src.utils.sql_identifiers import validate_identifier

logger = logging.getLogger(__name__)

#: documentation_embeddings is read without its embedding column, which does
#: not exist in the Lakebase target.
DOC_EMBEDDINGS_SELECT = (
    "SELECT id, source, title, content, doc_metadata, "
    "created_at, updated_at FROM documentation_embeddings"
)
DOC_EMBEDDINGS_COLUMNS = (
    "id",
    "source",
    "title",
    "content",
    "doc_metadata",
    "created_at",
    "updated_at",
)

#: Rows per multi-row INSERT statement.
_BATCH_SIZE = 200


def quoted_identifiers(names: List[str]) -> Composable:
    """``"a", "b"`` for an INSERT column list, each name validated first: they
    come from the source DB's result keys and double as bind names."""
    return SQL(", ").join(
        Identifier(validate_identifier(n, "column name"), quote=True) for n in names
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


def normalized_json_value(value: object) -> object:
    """A JSON column's value for the sync INSERT: invalid JSON text is quoted."""
    if isinstance(value, str):
        try:
            json.loads(value)
        except ValueError:
            return json.dumps(value)
    elif isinstance(value, (dict, list)):
        return json.dumps(value)
    return value


def normalized_datetime_value(value: str) -> object:
    """A datetime column's ISO 8601 text as a datetime; other text stays a string."""
    with contextlib.suppress(ValueError):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value


def _clear_target_table(
    lakebase_conn: Connection, table_name: str, safe_table: str
) -> None:
    """Empty the Lakebase table before the copy, so re-runs hit no duplicate keys.

    (e.g. seed data inserted by a previous schema-only migration). Try DELETE
    first; fall back to TRUNCATE CASCADE for FK deps.
    """
    table = Identifier(safe_table, quote=True)
    try:
        lakebase_conn.execute(
            text(SQL("DELETE FROM {t}").format(t=table).render("postgresql"))
        )
        lakebase_conn.commit()
    except SQLAlchemyError:
        lakebase_conn.rollback()
        try:
            lakebase_conn.execute(
                text(
                    SQL("TRUNCATE TABLE {t} CASCADE")
                    .format(t=table)
                    .render("postgresql")
                )
            )
            lakebase_conn.commit()
        except SQLAlchemyError as trunc_err:
            lakebase_conn.rollback()
            logger.warning("  ↳ Could not clear %s: %s", table_name, trunc_err)
    logger.debug("  ↳ Cleared existing data from %s", table_name)


def _target_insert_columns(
    lakebase_conn: Connection, table_name: str, columns: List[str]
) -> List[str]:
    """The source columns that ALSO exist in the Lakebase target.

    Drops legacy/removed source columns (e.g. memory_backends.
    enable_short_term/long_term/entity/relationship_retrieval, dropped in the
    unified-memory refactor). Otherwise the INSERT fails with: column
    "enable_short_term" ... does not exist. All source columns are kept when
    the target cannot be introspected.
    """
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
    except SQLAlchemyError as col_err:
        logger.warning(
            "  ↳ %s: could not introspect target columns (%s); "
            "inserting all source columns",
            table_name,
            col_err,
        )
        return insert_columns
    if target_columns:
        dropped = [c for c in columns if c not in target_columns]
        if dropped:
            logger.warning(
                "  ↳ %s: skipping column(s) absent in Lakebase target "
                "(legacy/removed): %s",
                table_name,
                dropped,
            )
        insert_columns = [c for c in columns if c in target_columns]
    return insert_columns


@dataclass(frozen=True)
class _InsertTarget:
    """Where the sync copy inserts: the table and the columns both sides share."""

    table_name: str
    safe_table: str
    insert_columns: List[str]
    column_list: Composable


def _insert_in_batches(
    lakebase_conn: Connection,
    target: _InsertTarget,
    converted_rows: List[Dict[str, object]],
) -> None:
    """INSERT the rows with one multi-row VALUES statement per batch.

    pg8000's executemany sends one INSERT per row which is very slow over SSL.
    Building a single INSERT … VALUES (…),(…),… per batch sends one statement
    for the whole batch — much faster.
    """
    total_inserted = 0
    for batch_start in range(0, len(converted_rows), _BATCH_SIZE):
        batch = converted_rows[batch_start : batch_start + _BATCH_SIZE]

        multi_insert_sql, params = _multi_row_insert(
            target.safe_table, target.column_list, target.insert_columns, batch
        )
        lakebase_conn.execute(text(multi_insert_sql), params)
        lakebase_conn.commit()
        total_inserted += len(batch)
        if len(converted_rows) > _BATCH_SIZE:
            logger.info(
                "  ↳ %s: %s/%s rows inserted",
                target.table_name,
                total_inserted,
                len(converted_rows),
            )


def fetch_source_rows(
    source_engine: Engine, select_sql: str, is_sqlite: bool
) -> Tuple[Sequence[Sequence[object]], List[str]]:
    """``(rows, column names)`` of one SELECT on the source database."""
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
    return rows, columns


def write_rows_sync(
    lakebase_engine: Engine,
    table_name: str,
    safe_table: str,
    columns: List[str],
    converted_rows: List[Dict[str, object]],
) -> None:
    """Replace the Lakebase table's rows with ``converted_rows``.

    The column names are validated (``quoted_identifiers``) before the target
    table is cleared, so a hostile source column never costs the target its rows.
    """
    with lakebase_engine.connect() as lakebase_conn:
        lakebase_conn.execute(text(f"SET search_path TO {database_schema()}"))
        lakebase_conn.commit()

        insert_columns = _target_insert_columns(lakebase_conn, table_name, columns)
        target = _InsertTarget(
            table_name, safe_table, insert_columns, quoted_identifiers(insert_columns)
        )
        _clear_target_table(lakebase_conn, table_name, safe_table)
        _insert_in_batches(lakebase_conn, target, converted_rows)
