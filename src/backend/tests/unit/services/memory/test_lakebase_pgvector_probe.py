"""initialize_tables finds pgvector with ONE catalog query and creates it at most once.

It used to try ``CREATE EXTENSION`` for 'vector' and then 'pgvector', each in
its own savepoint. Now one query reads what is installed and what the instance
offers, and only the offered name is created.
"""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.services.memory.config import lakebase_service
from src.services.memory.config.lakebase_service import (
    PGVECTOR_ADMIN_INSTRUCTIONS,
    LakebaseMemoryService,
)


class _Savepoint:
    """``session.begin_nested()``: an async context manager that re-raises."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _session(installed, available, create_error=None):
    probe = MagicMock()
    probe.one.return_value = (installed, available)

    async def execute(statement, *args, **kwargs):
        if "CREATE EXTENSION" in str(statement) and create_error is not None:
            raise create_error
        return probe if "pg_available_extensions" in str(statement) else MagicMock()

    session = MagicMock()
    session.execute = AsyncMock(side_effect=execute)
    session.begin_nested = MagicMock(side_effect=lambda: _Savepoint())
    return session


async def _initialize(session):
    @asynccontextmanager
    async def fake_session(**_kwargs):
        yield session

    with patch.object(lakebase_service, "get_lakebase_session", fake_session):
        return await LakebaseMemoryService().initialize_tables()


def _statements(session):
    return [str(call.args[0]) for call in session.execute.await_args_list]


@pytest.mark.asyncio
async def test_an_installed_extension_is_used_and_nothing_is_created():
    session = _session("vector", "vector")

    result = await _initialize(session)

    assert result["success"] is True
    assert not any("CREATE EXTENSION" in s for s in _statements(session))


@pytest.mark.asyncio
async def test_the_offered_extension_name_is_created_once():
    session = _session(None, "pgvector")

    result = await _initialize(session)

    assert result["success"] is True
    creates = [s for s in _statements(session) if "CREATE EXTENSION" in s]
    assert creates == ["CREATE EXTENSION IF NOT EXISTS pgvector WITH SCHEMA public"]
    assert not any("SAVEPOINT" in s for s in _statements(session))


@pytest.mark.asyncio
async def test_a_refused_create_reports_the_admin_instructions():
    session = _session(None, "vector", SQLAlchemyError("permission denied"))

    result = await _initialize(session)

    assert result["success"] is False
    assert result["message"] == PGVECTOR_ADMIN_INSTRUCTIONS


@pytest.mark.asyncio
async def test_no_extension_on_offer_is_never_created():
    session = _session(None, None)

    result = await _initialize(session)

    assert result["success"] is False
    assert result["message"] == PGVECTOR_ADMIN_INSTRUCTIONS
    assert session.execute.await_count == 1
