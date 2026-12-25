"""Row counts for the tables a Lakebase database lists, one entry per table.

Used by ``LakebaseService.check_lakebase_tables``. Two statements in all, however
many tables there are: one asks which of them this role may read, one counts
those. A table that cannot be counted is reported with ``row_count`` -1 and the
reason, so one bad table cannot hide the rest.

The read check matters on PostgreSQL. A COUNT that fails there aborts the whole
transaction, so counting a table the role may not read (another installation's
schema in a shared database) used to fail every table after it, and the caller's
own checks in the same transaction too. The count runs in a savepoint for the
same reason: if it still fails, the caller's transaction stays usable.
"""

from typing import List, NotRequired, Sequence, Tuple, TypedDict

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection
from sqlalchemy.types import Text

from src.utils.sql_compose import Identifier
from src.utils.sql_identifiers import validate_identifier as _validate_identifier
from src.utils.sql_row_counts import row_counts_statement


class TableRowCount(TypedDict):
    """One listed table: its row count, or the error that stopped the count."""

    schema: str
    table: str
    row_count: NotRequired[int]
    error: NotRequired[str]


_NamedTable = Tuple[TableRowCount, Identifier]

# The qualified names (as rendered for PostgreSQL) this role may SELECT from.
# A name that no longer resolves is not readable; CASE keeps has_table_privilege
# from being asked about it, since it raises for a missing relation.
_READABLE_SQL = text("""
    SELECT name FROM unnest(:names) AS name
    WHERE CASE WHEN to_regclass(name) IS NULL THEN false
               ELSE has_table_privilege(to_regclass(name), 'SELECT') END
    """).bindparams(bindparam("names", type_=ARRAY(Text)))

_NOT_READABLE = "not readable by this role (no SELECT privilege, or dropped)"


def _fail(entry: TableRowCount, error: str) -> None:
    entry["row_count"] = -1
    entry["error"] = error


def _named(entries: List[TableRowCount]) -> List[_NamedTable]:
    """Each entry with a safe name, paired with it; an unsafe one is failed."""
    named: List[_NamedTable] = []
    for entry in entries:
        try:
            name = Identifier(
                _validate_identifier(entry["schema"], "schema name"),
                _validate_identifier(entry["table"], "table name"),
                quote=True,
            )
        except ValueError as e:
            _fail(entry, str(e))
            continue
        named.append((entry, name))
    return named


async def _readable(
    conn: AsyncConnection, named: List[_NamedTable]
) -> List[_NamedTable]:
    """The named tables this role may read; the others are failed."""
    rendered = [name.render("postgresql") for _, name in named]
    result = await conn.execute(_READABLE_SQL, {"names": rendered})
    readable_names = {row[0] for row in result.fetchall()}
    readable: List[_NamedTable] = []
    for (entry, name), qualified in zip(named, rendered, strict=True):
        if qualified in readable_names:
            readable.append((entry, name))
        else:
            _fail(entry, _NOT_READABLE)
    return readable


async def _count(conn: AsyncConnection, readable: List[_NamedTable]) -> None:
    """Fill in every readable table's count with one statement, in a savepoint."""
    statement = text(
        row_counts_statement([name for _, name in readable]).render("postgresql")
    )
    try:
        async with conn.begin_nested():
            counts = (await conn.execute(statement)).one()
    except SQLAlchemyError as e:
        for entry, _ in readable:
            _fail(entry, str(e))
        return
    for (entry, _), count in zip(readable, counts, strict=True):
        entry["row_count"] = int(count)


async def count_table_rows(
    conn: AsyncConnection, tables: Sequence[Sequence[str]]
) -> List[TableRowCount]:
    """``(schema, table)`` pairs in, one info dict per pair out, in order."""
    entries: List[TableRowCount] = [
        {"schema": schema, "table": table} for schema, table in tables
    ]
    named = _named(entries)
    if named:
        readable = await _readable(conn, named)
        if readable:
            await _count(conn, readable)
    return entries
