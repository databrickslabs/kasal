"""restore_json_tables empties every table with ONE TRUNCATE before inserting.

Truncating table by table between inserts could undo a restore: TRUNCATE parent
CASCADE also empties the tables that reference it, so a child restored before
its parent lost its rows.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest

from src.repositories.database_backup.postgres_restore import restore_json_tables


def _session():
    session = MagicMock()
    session.execute = AsyncMock()
    return session


def _statements(session):
    return [str(call.args[0]) for call in session.execute.await_args_list]


@pytest.mark.asyncio
async def test_one_truncate_for_every_table_comes_before_any_insert():
    session = _session()

    summaries = await restore_json_tables(
        session,
        {
            "agents": [{"id": 1, "name": "a"}],
            "crews": [{"id": 1}, {"id": 2}],
        },
    )

    statements = _statements(session)
    assert statements[0] == "TRUNCATE TABLE agents, crews CASCADE"
    assert [s for s in statements if s.startswith("TRUNCATE")] == statements[:1]
    assert statements[1:] == [
        "INSERT INTO agents (id, name) VALUES (:id, :name)",
        "INSERT INTO crews (id) VALUES (:id)",
    ]
    assert summaries == ["agents (1 rows)", "crews (2 rows)"]


@pytest.mark.asyncio
async def test_an_unsafe_table_name_stops_the_restore_before_anything_runs():
    session = _session()

    with pytest.raises(ValueError, match="Invalid SQL table name"):
        await restore_json_tables(
            session, {"agents": [{"id": 1}], "x; DROP TABLE y": [{"id": 1}]}
        )

    session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_nothing_to_restore_runs_nothing():
    session = _session()

    assert await restore_json_tables(session, {}) == []
    session.execute.assert_not_awaited()
