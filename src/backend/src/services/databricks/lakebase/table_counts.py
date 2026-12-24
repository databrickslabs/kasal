"""Row counts for the tables a Lakebase database lists, one entry per table.

Used by ``LakebaseService.check_lakebase_tables``. A table whose count fails is
reported with ``row_count`` -1 and the error, so one bad table cannot hide the rest.
"""

from typing import List, Sequence, TypedDict

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection

from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import validate_identifier as _validate_identifier


class TableRowCount(TypedDict, total=False):
    """One listed table: its row count, or the error that stopped the count."""

    schema: str
    table: str
    row_count: int
    error: str


async def count_table_rows(
    conn: AsyncConnection, tables: Sequence[Sequence[str]]
) -> List[TableRowCount]:
    """``(schema, table)`` pairs in, one info dict per pair out, in order."""
    tables_info: List[TableRowCount] = []
    for schema, table in tables:
        try:
            count_sql = (
                SQL("SELECT COUNT(*) FROM {t}")
                .format(
                    t=Identifier(
                        _validate_identifier(schema, "schema name"),
                        _validate_identifier(table, "table name"),
                        quote=False,
                    )
                )
                .render("postgresql")
            )
            count_result = await conn.execute(text(count_sql))
            tables_info.append(
                {
                    "schema": schema,
                    "table": table,
                    "row_count": count_result.scalar() or 0,
                }
            )
        except (SQLAlchemyError, ValueError) as e:
            tables_info.append(
                {
                    "schema": schema,
                    "table": table,
                    "row_count": -1,
                    "error": str(e),
                }
            )
    return tables_info
