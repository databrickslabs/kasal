"""PostgreSQL -> SQLite file: the ``export_format="sqlite"`` backup.

The caller owns the temporary file: it creates the path, hands it here, and
reads and removes the file afterwards.
"""

import sqlite3
import tempfile
from dataclasses import dataclass
from typing import List, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.repositories.database_backup.common import (
    public_column_rows,
    public_table_names,
    sqlite_insert,
)
from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import validate_identifier
from src.utils.sqlite_backup_values import sqlite_row_values

logger = LoggerManager.get_instance().system


@dataclass(frozen=True)
class SqliteExport:
    """What was written into the SQLite file."""

    table_count: int
    total_rows: int


def new_temp_db_path(content: bytes = b"") -> str:
    """Write ``content`` to a new ``.db`` temporary file and return its path."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp_file:
        tmp_file.write(content)
        return tmp_file.name


def sqlite_column_type(col_type: str) -> str:
    """The SQLite storage class for a PostgreSQL data type name.

    Order matters: ``int`` is tested before ``bool``, and anything that is not
    numeric or boolean (dates, timestamps, JSON, text) is stored as TEXT.
    """
    lowered = col_type.lower()
    if "int" in lowered or "serial" in lowered:
        return "INTEGER"
    if any(kind in lowered for kind in ("numeric", "decimal", "float", "double")):
        return "REAL"
    if "bool" in lowered:
        return "INTEGER"  # SQLite uses 0/1 for boolean
    return "TEXT"  # text, dates (ISO format) and JSON (as text)


def _column_definition(col_name: str, col_type: str, is_nullable: str) -> str:
    sqlite_type = sqlite_column_type(col_type)
    null_constraint = "" if is_nullable == "YES" else " NOT NULL"
    validate_identifier(col_name, "column name")
    # Handle primary key
    if col_name == "id" and "int" in col_type.lower():
        return f"{col_name} {sqlite_type} PRIMARY KEY{null_constraint}"
    return f"{col_name} {sqlite_type}{null_constraint}"


def _create_table_sql(table: str, columns: Sequence[tuple]) -> str:
    definitions = [
        _column_definition(col_name, col_type, is_nullable)
        for col_name, col_type, is_nullable in columns
    ]
    return (
        SQL("CREATE TABLE IF NOT EXISTS {t} ({cols})")
        .format(
            t=Identifier(table, quote=False),
            cols=SQL(", ").join(SQL(d) for d in definitions),
        )
        .render("sqlite")
    )


async def _copy_table(
    session: AsyncSession,
    cursor: sqlite3.Cursor,
    table: str,
    columns: Sequence[tuple],
) -> int:
    """Create ``table`` in SQLite and fill it from PostgreSQL; return the row count."""
    validate_identifier(table, "table name")
    cursor.execute(_create_table_sql(table, columns))

    result = await session.execute(
        text(
            SQL("SELECT * FROM {t}")
            .format(t=Identifier(table, quote=False))
            .render("postgresql")
        )
    )
    rows = result.fetchall()
    if not rows:
        return 0

    col_names: List[str] = [col[0] for col in columns]
    for col_name in col_names:
        validate_identifier(col_name, "column name")
    # Convert every row, then insert them in one executemany.
    cursor.executemany(
        sqlite_insert(table, col_names), [sqlite_row_values(row) for row in rows]
    )
    logger.info(
        "Converted %d rows from PostgreSQL table %s to SQLite", len(rows), table
    )
    return len(rows)


async def build_sqlite_from_postgres(
    session: AsyncSession, db_path: str
) -> SqliteExport:
    """Write every ``public`` table of the session's database into ``db_path``."""
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        pg_tables = await public_table_names(session)
        # Every table's columns in one catalogue read, not one per table.
        columns_by_table = await public_column_rows(session)

        total_rows = 0
        for table_name in pg_tables:
            total_rows += await _copy_table(
                session, cursor, table_name, columns_by_table.get(table_name, [])
            )
        conn.commit()
    finally:
        conn.close()
    return SqliteExport(table_count=len(pg_tables), total_rows=total_rows)
