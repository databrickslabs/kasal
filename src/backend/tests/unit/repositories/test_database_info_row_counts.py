"""Database info counts every table in ONE statement, on SQLite and PostgreSQL."""

import sqlite3
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.repositories.database_backup.database_info import (
    postgres_database_info,
    sqlite_database_info,
)


def test_sqlite_counts_every_table(tmp_path):
    db_path = tmp_path / "app.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE agents (id INTEGER);
        CREATE TABLE tasks (id INTEGER);
        CREATE TABLE "order" (id INTEGER);
        INSERT INTO agents VALUES (1), (2), (3);
        INSERT INTO "order" VALUES (1);
        """)
    conn.close()

    info = sqlite_database_info(str(db_path))

    assert info["tables"] == {"agents": 3, "tasks": 0, "order": 1}
    assert info["total_tables"] == 3


def test_sqlite_with_no_tables_runs_no_count(tmp_path):
    db_path = tmp_path / "empty.db"
    sqlite3.connect(db_path).close()

    info = sqlite_database_info(str(db_path))

    assert info["tables"] == {}


@pytest.mark.asyncio
async def test_postgres_counts_all_tables_in_one_statement():
    schema = MagicMock()
    schema.scalar.return_value = "kasal"
    listing = MagicMock()
    listing.fetchall.return_value = [("agents",), ("tasks",), ("crews",)]
    counts = MagicMock()
    counts.one.return_value = (4, 0, 9)
    size = MagicMock()
    size.scalar.return_value = 2048
    session = MagicMock()
    session.execute = AsyncMock(side_effect=[schema, listing, counts, size])

    info = await postgres_database_info(session)

    assert info["tables"] == {"agents": 4, "tasks": 0, "crews": 9}
    statements = [str(call.args[0]) for call in session.execute.await_args_list]
    count_statements = [s for s in statements if "COUNT(*)" in s]
    assert count_statements == [
        "SELECT (SELECT COUNT(*) FROM kasal.agents) AS c0, "
        "(SELECT COUNT(*) FROM kasal.tasks) AS c1, "
        "(SELECT COUNT(*) FROM kasal.crews) AS c2"
    ]


@pytest.mark.asyncio
async def test_postgres_refuses_an_unsafe_table_name_before_counting():
    schema = MagicMock()
    schema.scalar.return_value = None
    listing = MagicMock()
    listing.fetchall.return_value = [("agents",), ("x; DROP TABLE y",)]
    session = MagicMock()
    session.execute = AsyncMock(side_effect=[schema, listing])

    with pytest.raises(ValueError, match="Invalid SQL table name"):
        await postgres_database_info(session)

    assert session.execute.await_count == 2
