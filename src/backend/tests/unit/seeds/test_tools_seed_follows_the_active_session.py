"""The tools seeder reads and writes through the same database, even across a swap.

At startup the seeders run while the session factory is still pointed at the
local database; the factory is then swapped to Lakebase. A seeder that read the
existing tool ids up front and wrote afterwards inserted rows Lakebase already
held, and every insert failed with a unique violation on ``tools_pkey``. These
tests make the swap happen between the seeder's first session and its writes.
The seeder now reads and writes every tool in one session, so the run lands
whole in whichever database that session opened on.
"""

import pytest
from sqlalchemy import create_engine, event, func, select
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


async def test_a_swap_during_a_first_run_seeds_every_tool_into_one_database(
    local_and_lakebase, monkeypatch
):
    """One session reads and writes every tool, so a run is never split.

    It used to open a session per tool, so a swap after the first left one tool
    on the local file and the rest on Lakebase. The next start seeds Lakebase.
    """
    local, lakebase = local_and_lakebase
    opened = 0

    def swapping_factory():
        nonlocal opened
        opened += 1
        return (local if opened == 1 else lakebase).open()

    monkeypatch.setattr(tool_seed, "async_session_factory", swapping_factory)
    await tool_seed.seed_async()

    assert await local.tool_count() == len(tool_seed.tools_data)
    assert await lakebase.tool_count() == 0


async def test_every_shipped_tool_is_read_in_one_query(local_and_lakebase, monkeypatch):
    local, _ = local_and_lakebase
    statements = []
    event.listen(
        local.engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, sql, *rest: statements.append(sql),
    )
    monkeypatch.setattr(tool_seed, "async_session_factory", local.open)

    await tool_seed.seed_async()

    reads = [s for s in statements if s.lstrip().upper().startswith("SELECT")]
    # One read for the upsert and one for the sweep of tools no longer shipped,
    # however many tools there are.
    assert len(reads) == 2
    assert await local.tool_count() == len(tool_seed.tools_data)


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
