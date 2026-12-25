"""Table counts, size and recent memory backends, for SQLite and PostgreSQL.

Both readers return the same keys so the caller can present either one. The
caller decides which database to read and resolves the SQLite path; this
module only reads.
"""

import os
import sqlite3
from datetime import datetime
from typing import Dict, List, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import validate_identifier
from src.utils.sql_row_counts import row_counts_statement


def memory_backend_rows(rows: Sequence[Sequence[object]]) -> List[Dict[str, object]]:
    """``memory_backends`` select rows as the dicts the info payload carries."""
    return [
        {
            "id": row[0],
            "name": row[1],
            "backend_type": row[2],
            "is_default": bool(row[3]),
            "created_at": str(row[4]) if row[4] else None,
            "group_id": row[5] if len(row) > 5 else None,
        }
        for row in rows
    ]


def sqlite_database_info(db_path: str) -> Dict[str, object]:
    """Info about the SQLite file at ``db_path``. The file must exist."""
    file_stats = os.stat(db_path)

    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()

        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [row[0] for row in cursor.fetchall()]

        # Every table's row count, in one statement.
        table_info: Dict[str, int] = {}
        if tables:
            names = [
                Identifier(validate_identifier(table, "table name"), quote=True)
                for table in tables
            ]
            cursor.execute(row_counts_statement(names).render("sqlite"))
            table_info = dict(zip(tables, cursor.fetchone(), strict=True))

        # Get memory backends if table exists
        memory_backends: List[Dict[str, object]] = []
        if "memory_backends" in table_info:
            cursor.execute("""
                SELECT id, name, backend_type, is_default, created_at, group_id
                FROM memory_backends
                ORDER BY created_at DESC
                LIMIT 5
            """)
            memory_backends = memory_backend_rows(cursor.fetchall())
    finally:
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


async def _target_schema(session: AsyncSession) -> str:
    """``kasal`` on a Lakebase session (the installation schema), else ``public``."""
    schema_check = await session.execute(
        text(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'kasal'"
        )
    )
    return "kasal" if schema_check.scalar() is not None else "public"


async def postgres_database_info(session: AsyncSession) -> Dict[str, object]:
    """Info about the PostgreSQL / Lakebase database behind ``session``."""
    target_schema = await _target_schema(session)

    result = await session.execute(
        text("SELECT tablename FROM pg_tables WHERE schemaname = :schema"),
        {"schema": target_schema},
    )
    tables = [row[0] for row in result.fetchall()]

    # Every table's row count, in one statement: one round trip, not one per table.
    table_info: Dict[str, object] = {}
    if tables:
        names = [
            Identifier(
                target_schema, validate_identifier(table, "table name"), quote=False
            )
            for table in tables
        ]
        result = await session.execute(
            text(row_counts_statement(names).render("postgresql"))
        )
        table_info = dict(zip(tables, result.one(), strict=True))

    result = await session.execute(text("SELECT pg_database_size(current_database())"))
    db_size = result.scalar()

    # Get memory backends if table exists
    memory_backends: List[Dict[str, object]] = []
    if "memory_backends" in table_info:
        result = await session.execute(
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
        memory_backends = memory_backend_rows(result.fetchall())

    return {
        "success": True,
        "database_type": "postgres",
        "size": db_size,
        "tables": table_info,
        "total_tables": len(tables),
        "memory_backends": memory_backends,
    }
