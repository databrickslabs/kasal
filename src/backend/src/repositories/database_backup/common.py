"""Catalogue reads and SQLite helpers shared by the backup modules.

Nothing here opens a session or commits one: every function takes the session
(or cursor) it works on from the caller.
"""

import asyncio
import os
from typing import Dict, List, Sequence, Tuple

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import validate_identifier


async def path_exists(path: str) -> bool:
    """``os.path.exists`` off the event loop."""
    return await asyncio.to_thread(os.path.exists, path)


async def public_table_names(session: AsyncSession) -> List[str]:
    """Every table in the ``public`` schema, sorted by name."""
    result = await session.execute(
        text(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
        )
    )
    return [row[0] for row in result.fetchall()]


async def public_column_rows(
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


def sqlite_column_names(pragma_rows: Sequence[Sequence[object]]) -> List[str]:
    """Column names from ``PRAGMA table_info`` rows, each validated.

    On restore they come from the uploaded file, so they are checked before
    the target table is cleared: a hostile name skips that table intact.
    """
    return [validate_identifier(str(row[1]), "column name") for row in pragma_rows]


def sqlite_insert(table: str, column_names: List[str]) -> str:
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
