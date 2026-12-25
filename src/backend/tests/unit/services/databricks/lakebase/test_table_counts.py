"""count_table_rows: two statements for any number of tables, failures per table.

One statement asks which listed tables the role may read, one counts those. A
table it may not read is reported, never counted: on PostgreSQL a failed COUNT
aborts the transaction, which used to fail every table after it.
"""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.services.databricks.lakebase.table_counts import count_table_rows


class _Conn:
    """An AsyncConnection stand-in: scripted results, statements recorded."""

    def __init__(self, results):
        self.execute = AsyncMock(side_effect=results)
        self.savepoints = 0
        self.rolled_back = 0

    @asynccontextmanager
    async def begin_nested(self):
        self.savepoints += 1
        try:
            yield
        except BaseException:
            self.rolled_back += 1
            raise

    def sql(self):
        return [str(call.args[0]) for call in self.execute.await_args_list]


def _readable(*names):
    result = MagicMock()
    result.fetchall.return_value = [(name,) for name in names]
    return result


def _counts(*values):
    result = MagicMock()
    result.one.return_value = values
    return result


@pytest.mark.asyncio
async def test_all_tables_are_counted_in_one_statement():
    conn = _Conn([_readable('"kasal"."agents"', '"public"."tasks"'), _counts(3, 0)])

    infos = await count_table_rows(conn, [("kasal", "agents"), ("public", "tasks")])

    assert infos == [
        {"schema": "kasal", "table": "agents", "row_count": 3},
        {"schema": "public", "table": "tasks", "row_count": 0},
    ]
    assert conn.execute.await_count == 2
    readable_call = conn.execute.await_args_list[0]
    assert readable_call.args[1] == {"names": ['"kasal"."agents"', '"public"."tasks"']}
    assert conn.sql()[1] == (
        'SELECT (SELECT COUNT(*) FROM "kasal"."agents") AS c0, '
        '(SELECT COUNT(*) FROM "public"."tasks") AS c1'
    )
    assert conn.savepoints == 1


@pytest.mark.asyncio
async def test_a_table_the_role_cannot_read_is_reported_not_counted():
    conn = _Conn([_readable('"public"."tasks"'), _counts(7)])

    infos = await count_table_rows(
        conn, [("other_app", "secrets"), ("public", "tasks")]
    )

    assert infos[0]["row_count"] == -1
    assert "not readable" in infos[0]["error"]
    assert infos[1] == {"schema": "public", "table": "tasks", "row_count": 7}
    assert "other_app" not in conn.sql()[1]


@pytest.mark.asyncio
async def test_an_unsafe_name_is_recorded_as_an_error_and_never_sent():
    conn = _Conn([_readable('"public"."tasks"'), _counts(7)])

    infos = await count_table_rows(
        conn, [("public", "drop; table"), ("public", "tasks")]
    )

    assert infos[0]["row_count"] == -1
    assert "Invalid SQL table name" in infos[0]["error"]
    assert infos[1] == {"schema": "public", "table": "tasks", "row_count": 7}
    assert conn.execute.await_args_list[0].args[1] == {"names": ['"public"."tasks"']}


@pytest.mark.asyncio
async def test_a_failing_count_rolls_back_its_savepoint_and_reports_every_table():
    conn = _Conn([_readable('"public"."a"', '"public"."b"'), SQLAlchemyError("boom")])

    infos = await count_table_rows(conn, [("public", "a"), ("public", "b")])

    assert [info["row_count"] for info in infos] == [-1, -1]
    assert all(info["error"] == "boom" for info in infos)
    assert conn.rolled_back == 1


@pytest.mark.asyncio
async def test_nothing_readable_runs_no_count():
    conn = _Conn([_readable()])

    infos = await count_table_rows(conn, [("other_app", "a")])

    assert infos[0]["row_count"] == -1
    assert conn.execute.await_count == 1


@pytest.mark.asyncio
async def test_no_tables_runs_nothing():
    conn = _Conn([])

    assert await count_table_rows(conn, []) == []
    assert conn.execute.await_count == 0
