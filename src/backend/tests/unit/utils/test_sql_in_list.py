"""``in_values``: one ``IN`` query for any list, on a real SQLite database."""

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, event, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import create_async_engine

from src.utils.sql_in_list import in_values

# Above both databases' bind-parameter caps (SQLite 32,766, PostgreSQL 32,767).
OVER_THE_CAP = 40_000

_metadata = MetaData()
_rows = Table(
    "rows", _metadata, Column("id", Integer, primary_key=True), Column("key", String)
)


@pytest.fixture
async def conn():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    statements = []
    event.listen(
        engine.sync_engine,
        "before_cursor_execute",
        lambda *args: statements.append(args[2]),
    )
    async with engine.begin() as connection:
        await connection.run_sync(_metadata.create_all)
        await connection.execute(
            _rows.insert(),
            [{"id": i, "key": f"k{i}"} for i in range(1, OVER_THE_CAP + 1)]
            + [{"id": OVER_THE_CAP + 1, "key": "o'brien"}],
        )
        statements.clear()
        yield connection, statements
    await engine.dispose()


@pytest.mark.asyncio
async def test_a_list_over_the_bind_cap_is_one_query(conn):
    connection, statements = conn
    keys = [f"k{i}" for i in range(1, OVER_THE_CAP + 1)]
    result = await connection.execute(
        select(_rows.c.id).where(in_values(_rows.c.key, keys))
    )
    assert len(result.all()) == OVER_THE_CAP
    assert len(statements) == 1


@pytest.mark.asyncio
async def test_integers(conn):
    connection, _ = conn
    result = await connection.execute(
        select(_rows.c.id).where(in_values(_rows.c.id, [3, 1, 2, 3]))
    )
    assert sorted(row.id for row in result) == [1, 2, 3]


@pytest.mark.asyncio
async def test_a_quote_is_a_value_and_cannot_change_the_statement(conn):
    connection, _ = conn
    result = await connection.execute(
        select(_rows.c.key).where(in_values(_rows.c.key, ["o'brien", "x' OR '1'='1"]))
    )
    assert [row.key for row in result] == ["o'brien"]


@pytest.mark.asyncio
async def test_an_empty_list_matches_nothing(conn):
    connection, _ = conn
    result = await connection.execute(
        select(_rows.c.id).where(in_values(_rows.c.id, []))
    )
    assert result.all() == []


def test_postgresql_renders_escaped_literals():
    statement = select(_rows.c.id).where(in_values(_rows.c.key, ["a", "b'c"]))
    sql = str(
        statement.compile(
            dialect=postgresql.asyncpg.dialect(),
            compile_kwargs={"render_postcompile": True},
        )
    )
    assert "IN ('a', 'b''c')" in sql
