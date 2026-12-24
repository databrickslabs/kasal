"""Tests for table_counts.count_table_rows: one COUNT per listed table, errors recorded."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.services.databricks.lakebase.table_counts import count_table_rows


def _conn(scalars):
    results = []
    for value in scalars:
        result = MagicMock()
        result.scalar.return_value = value
        results.append(result)
    conn = AsyncMock()
    conn.execute = AsyncMock(side_effect=results)
    return conn


@pytest.mark.asyncio
async def test_counts_each_table_with_a_schema_qualified_name():
    conn = _conn([3, 0])

    infos = await count_table_rows(conn, [("kasal", "agents"), ("public", "tasks")])

    assert infos == [
        {"schema": "kasal", "table": "agents", "row_count": 3},
        {"schema": "public", "table": "tasks", "row_count": 0},
    ]
    sqls = [str(c.args[0]) for c in conn.execute.await_args_list]
    assert sqls == [
        "SELECT COUNT(*) FROM kasal.agents",
        "SELECT COUNT(*) FROM public.tasks",
    ]


@pytest.mark.asyncio
async def test_an_unsafe_name_is_recorded_as_an_error_and_the_rest_still_count():
    conn = _conn([7])

    infos = await count_table_rows(
        conn, [("public", "drop; table"), ("public", "tasks")]
    )

    assert infos[0]["row_count"] == -1
    assert "Invalid SQL table name" in infos[0]["error"]
    assert infos[1] == {"schema": "public", "table": "tasks", "row_count": 7}
    assert conn.execute.await_count == 1


@pytest.mark.asyncio
async def test_a_failing_count_is_recorded_without_stopping_the_loop():
    failing = MagicMock()
    failing.scalar.side_effect = SQLAlchemyError("boom")
    ok = MagicMock()
    ok.scalar.return_value = 2
    conn = AsyncMock()
    conn.execute = AsyncMock(side_effect=[failing, ok])

    infos = await count_table_rows(conn, [("public", "a"), ("public", "b")])

    assert infos[0]["row_count"] == -1 and infos[0]["error"] == "boom"
    assert infos[1]["row_count"] == 2
