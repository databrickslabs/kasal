"""The tools seeder reads and writes through the same database, even across a swap.

At startup the seeders run while the session factory is still pointed at the
local database; the factory is then swapped to Lakebase. A seeder that read the
existing tool ids up front and wrote afterwards inserted rows Lakebase already
held, and every insert failed with a unique violation on ``tools_pkey``. These
tests make the swap happen between the seeder's first session and its writes.
"""

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from src.models.base import Base
from src.models.group_tool import GroupTool
from src.models.tool import Tool
from src.seeds import tools as tool_seed


class _Database:
    """A file database with the tables the tools seeder touches."""

    def __init__(self, path) -> None:
        sync = create_engine(f"sqlite:///{path}")
        Base.metadata.create_all(sync, tables=[Tool.__table__, GroupTool.__table__])
        sync.dispose()
        self.engine = create_async_engine(
            f"sqlite+aiosqlite:///{path}", poolclass=NullPool
        )
        self._sessions = async_sessionmaker(self.engine, expire_on_commit=False)

    def open(self):
        return self._sessions()

    async def tool_count(self) -> int:
        async with self.open() as session:
            return await session.scalar(
                select(func.count()).select_from(Tool).where(Tool.group_id.is_(None))
            )

    async def dispose(self) -> None:
        await self.engine.dispose()


@pytest.fixture
async def local_and_lakebase(tmp_path):
    local = _Database(tmp_path / "local.db")
    lakebase = _Database(tmp_path / "lakebase.db")
    try:
        yield local, lakebase
    finally:
        await local.dispose()
        await lakebase.dispose()


async def test_a_swap_between_the_first_read_and_the_writes_is_not_an_error(
    local_and_lakebase, monkeypatch
):
    local, lakebase = local_and_lakebase
    # An earlier start already put the shipped tools into the Lakebase database.
    monkeypatch.setattr(tool_seed, "async_session_factory", lakebase.open)
    await tool_seed.seed_async()

    # The swap lands mid-run: the first session still opens on the local file,
    # every later one on Lakebase, which already holds those rows.
    opened = 0

    def swapping_factory():
        nonlocal opened
        opened += 1
        return (local if opened == 1 else lakebase).open()

    monkeypatch.setattr(tool_seed, "async_session_factory", swapping_factory)
    await tool_seed.seed_async()  # raises SeederIncomplete when any write failed

    assert await lakebase.tool_count() == len(tool_seed.tools_data)


async def test_a_swap_during_a_first_run_still_seeds_every_tool(
    local_and_lakebase, monkeypatch
):
    local, lakebase = local_and_lakebase
    opened = 0

    def swapping_factory():
        nonlocal opened
        opened += 1
        return (local if opened == 1 else lakebase).open()

    monkeypatch.setattr(tool_seed, "async_session_factory", swapping_factory)
    await tool_seed.seed_async()

    assert await lakebase.tool_count() == len(tool_seed.tools_data) - 1
    assert await local.tool_count() == 1


async def test_a_database_that_cannot_be_read_fails_the_seed(monkeypatch):
    """The fix must not swallow errors: a database that cannot be used fails the seed."""
    monkeypatch.setattr(tool_seed, "async_session_factory", lambda: _Broken())
    with pytest.raises(RuntimeError, match="database unavailable"):
        await tool_seed.seed_async()


class _Broken:
    """A session whose every statement fails, as a dropped connection does."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, statement):
        raise RuntimeError("database unavailable")
