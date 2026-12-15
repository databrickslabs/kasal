"""Why a background write gets a connection of its own on local SQLite.

Every session of the local database shares one connection (StaticPool). SQLAlchemy writes with
RETURNING on SQLite, and the aiosqlite adapter reads a statement's rows in a second step after
executing it; until then the write is still in progress on the connection. A COMMIT of another
session that lands in between (a commit does not wait for the adapter's execute lock) fails with
"cannot commit transaction - SQL statements in progress": seen in a live run for the deferred
run-name write and the tools seeder. On a private connection the commit only waits for the
other write's lock (busy timeout) and goes through. Then the two call sites."""

import asyncio
from types import SimpleNamespace

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool, StaticPool


def _wal(dbapi_connection, _record):
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA journal_mode=WAL")
    cursor.close()


def _engine(path, poolclass):
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{path}",
        poolclass=poolclass,
        connect_args={"timeout": 5},
    )
    event.listen(engine.sync_engine, "connect", _wal)
    return engine


async def _prepare(engine):
    async with engine.begin() as conn:
        await conn.execute(text("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"))
        for i in range(5):
            await conn.execute(text(f"INSERT INTO t VALUES ({i}, 'n{i}')"))


_WRITE_IN_PROGRESS = "UPDATE t SET name = 'y' RETURNING id"


async def test_a_commit_on_the_shared_connection_fails_while_a_write_steps(tmp_path):
    shared = _engine(tmp_path / "a.db", StaticPool)
    await _prepare(shared)
    try:
        async with shared.connect() as other, shared.connect() as writer:
            rows = await other.stream(text(_WRITE_IN_PROGRESS))
            await rows.fetchmany(1)  # the write's rows are not all read yet
            await writer.execute(text("UPDATE t SET name = 'x' WHERE id = 1"))
            with pytest.raises(OperationalError, match="SQL statements in progress"):
                await writer.commit()
            await rows.close()
    finally:
        await shared.dispose()


async def test_a_private_connection_commits_once_the_other_write_ends(tmp_path):
    shared = _engine(tmp_path / "b.db", StaticPool)
    private = _engine(tmp_path / "b.db", NullPool)
    await _prepare(shared)
    try:
        async with shared.connect() as other:
            rows = await other.stream(text(_WRITE_IN_PROGRESS))
            await rows.fetchmany(1)

            async def write() -> None:
                async with private.connect() as writer:
                    await writer.execute(text("UPDATE t SET name = 'x' WHERE id = 1"))
                    await writer.commit()

            task = asyncio.ensure_future(write())
            await asyncio.sleep(0.2)  # the private write waits for the other one's lock
            await rows.close()
            await other.commit()
            await asyncio.wait_for(task, 5)
        async with private.connect() as check:
            name = await check.scalar(text("SELECT name FROM t WHERE id = 1"))
        assert name == "x"
    finally:
        await shared.dispose()
        await private.dispose()


async def test_the_deferred_run_name_is_written_on_a_private_connection(monkeypatch):
    from src.services.execution import status as module

    used = []

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id):
            return SimpleNamespace(id=1)

        async def update_execution(self, execution_id, data):
            return True

    class FakeSession:
        async def flush(self):
            return None

        async def commit(self):
            return None

    class Private:
        async def __aenter__(self):
            used.append("private")
            return FakeSession()

        async def __aexit__(self, *exc):
            return False

    async def shared(_op):
        raise AssertionError("the shared connection must not be used")

    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo)
    monkeypatch.setattr(module, "execute_db_operation_smart", shared)
    monkeypatch.setattr("src.db.session.get_isolated_db_session", lambda: Private())

    assert await module.ExecutionStatusService.update_run_name("j1", "Name") is True
    assert used == ["private"]


def test_the_tools_seeder_takes_a_private_connection_on_local_sqlite(monkeypatch):
    from src.seeds import tools as seed

    private = object()
    monkeypatch.setattr(
        "src.db.session._get_isolated_sqlite_session_factory", lambda: lambda: private
    )
    monkeypatch.setattr(
        seed, "async_session_factory", SimpleNamespace(is_lakebase=False)
    )
    monkeypatch.setattr(
        "src.config.settings.settings.DATABASE_URI", "sqlite+aiosqlite:///x.db"
    )
    assert seed._seed_session() is private


def test_the_tools_seeder_uses_a_lakebase_factory_as_it_is(monkeypatch):
    from src.seeds import tools as seed

    session = object()

    class Lakebase:
        is_lakebase = True

        def __call__(self):
            return session

    monkeypatch.setattr(seed, "async_session_factory", Lakebase())
    assert seed._seed_session() is session
