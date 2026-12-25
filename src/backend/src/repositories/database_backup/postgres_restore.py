"""Legacy JSON backup -> PostgreSQL tables.

The SQL-format restore does not live here: its statements are checked by
``utils/sql_backup_format`` and run one by one with a rollback on the first
failure, and that loop belongs with the repository that reports the result.

Nothing here commits; the caller owns the transaction.
"""

from typing import Dict, List, Mapping, Sequence, Tuple

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import validate_identifier

logger = LoggerManager.get_instance().system

#: ``{table: [{column: value, ...}, ...]}`` as the JSON backup holds it.
JsonTables = Mapping[str, Sequence[Mapping[str, object]]]


def _insert_sql(table: str, keys: Tuple[str, ...]) -> str:
    """``INSERT`` with one named bind parameter per column (``:col``)."""
    return (
        SQL("INSERT INTO {t} ({cols}) VALUES ({vals})")
        .format(
            t=Identifier(table, quote=False),
            cols=SQL(", ").join(Identifier(k, quote=False) for k in keys),
            vals=SQL(", ").join(SQL(":") + Identifier(k, quote=False) for k in keys),
        )
        .render("postgresql")
    )


def _group_rows_by_columns(
    rows: Sequence[Mapping[str, object]],
) -> Dict[Tuple[str, ...], List[Dict[str, object]]]:
    """Rows grouped by their column set, each column name validated."""
    by_columns: Dict[Tuple[str, ...], List[Dict[str, object]]] = {}
    for row_data in rows:
        # Validate all column names from backup JSON (untrusted source)
        for col_name in row_data.keys():
            validate_identifier(col_name, "column name")
        by_columns.setdefault(tuple(row_data.keys()), []).append(dict(row_data))
    return by_columns


async def restore_json_tables(session: AsyncSession, tables: JsonTables) -> List[str]:
    """Truncate every table in ``tables``, insert their rows; return the summaries.

    Every name is checked before anything runs, then ONE ``TRUNCATE`` empties all
    the tables. Truncating them one at a time, between inserts, could undo a
    restore: ``TRUNCATE parent CASCADE`` also empties every table referencing
    ``parent``, so a child restored before its parent lost its rows. Each
    table's rows are then inserted with one executemany per column set, not one
    statement per row.
    """
    # Validate table names from backup JSON (untrusted source)
    names = [validate_identifier(table_name, "table name") for table_name in tables]
    if names:
        await session.execute(
            text(
                SQL("TRUNCATE TABLE {tables} CASCADE")
                .format(
                    tables=SQL(", ").join(Identifier(n, quote=False) for n in names)
                )
                .render("postgresql")
            )
        )

    restored_tables: List[str] = []
    for table_name, rows in tables.items():
        for keys, group in _group_rows_by_columns(rows).items():
            await session.execute(text(_insert_sql(table_name, keys)), group)

        restored_tables.append(f"{table_name} ({len(rows)} rows)")
        logger.info("Restored %d rows to table %s", len(rows), table_name)
    return restored_tables
