"""The shared SQLite connection belongs to one event loop.

Regression for the StaticPool cross-loop failure: a session opened on a loop
other than the owner used the shared aiosqlite connection, whose asyncio.Lock
binds to the first loop that waits on it. The next waiter on another loop got
``RuntimeError: ... is bound to a different event loop`` and its thread could
hang at 0 % CPU. Seen in production in the OTel DB exporter's writes.

The file-backed stack below swaps the module-level engines for a real file
database, because the unit-test engine is ``:memory:`` (which is never routed).
"""

import asyncio
import threading
from types import SimpleNamespace

import pytest
from sqlalchemy import event, func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool, StaticPool

from src.db import engine_state
from src.db import session as session_mod
from src.db import sqlite_loop_ownership as ownership

JOIN_TIMEOUT = 60.0


@pytest.fixture
async def file_sqlite(tmp_path, monkeypatch):
    """A file-backed SQLite stack: shared StaticPool engine, owner reset."""
    import src.models.all_models  # noqa: F401 - registers every table on Base
    from src.models.base import Base

    uri = f"sqlite+aiosqlite:///{tmp_path / 'loop.db'}"
    monkeypatch.setattr(session_mod, "settings", SimpleNamespace(DATABASE_URI=uri))
    # The private-connection decision reads settings from engine_state.
    monkeypatch.setattr(engine_state, "settings", SimpleNamespace(DATABASE_URI=uri))
    shared = create_async_engine(
        uri,
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    event.listen(shared.sync_engine, "connect", session_mod.configure_sqlite)
    shared_factory = async_sessionmaker(shared, expire_on_commit=False, autoflush=False)
    monkeypatch.setattr(session_mod, "_local_session_factory", shared_factory)
    monkeypatch.setattr(session_mod.async_session_factory, "_factory", shared_factory)
    # On SQLite the fresh-engine helper reads ``nullpool_engine``, which is the
    # same shared StaticPool engine, so it must point at the file too.
    monkeypatch.setattr(session_mod, "engine", shared)
    monkeypatch.setattr(session_mod, "nullpool_engine", shared)
    monkeypatch.setattr(session_mod, "pooled_engine", shared)
    monkeypatch.setattr("src.db.engine_state._isolated_sqlite_engine", None)
    monkeypatch.setattr("src.db.engine_state._isolated_sqlite_session_factory", None)
    ownership.reset_db_owner_loop()

    async with shared.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    yield SimpleNamespace(uri=uri, shared=shared, factory=shared_factory)

    ownership.reset_db_owner_loop()
    isolated = engine_state._isolated_sqlite_engine
    if isolated is not None:
        await isolated.dispose()
    await shared.dispose()


async def _seed_execution(job_id: str) -> None:
    from src.models.execution_history import ExecutionHistory

    async with session_mod.async_session_factory() as session:
        session.add(ExecutionHistory(job_id=job_id, status="running"))
        await session.commit()


async def _hold_owner_loop_busy(rounds: int) -> None:
    """Keep the owner loop waiting on the shared connection while a thread writes."""

    async def burst() -> None:
        async with session_mod.async_session_factory() as session:
            for _ in range(5):
                await session.execute(text("select 1"))

    for _ in range(rounds):
        await asyncio.gather(*(burst() for _ in range(30)))


def _run_in_thread(target):
    """Run ``target`` in a thread; return (thread, outcome dict)."""
    outcome: dict = {}

    def body() -> None:
        try:
            outcome["value"] = target()
        except BaseException as exc:  # noqa: BLE001 - asserted by the test
            outcome["error"] = exc

    thread = threading.Thread(target=body, daemon=True)
    thread.start()
    return thread, outcome


def _probe_bind_from_thread(allow: bool):
    """Open a session on a fresh loop in a thread; return the engine it uses."""

    async def probe():
        if allow:
            with ownership.allow_foreign_loop_sessions():
                async with session_mod.async_session_factory() as session:
                    return session.bind
        async with session_mod.async_session_factory() as session:
            return session.bind

    return asyncio.run(probe())


async def test_owner_loop_session_uses_shared_connection(file_sqlite):
    ownership.register_db_owner_loop()
    async with session_mod.async_session_factory() as session:
        assert session.bind is file_sqlite.shared


async def test_foreign_loop_session_gets_private_connection(file_sqlite):
    ownership.register_db_owner_loop()
    thread, outcome = _run_in_thread(lambda: _probe_bind_from_thread(allow=True))
    await asyncio.to_thread(thread.join, JOIN_TIMEOUT)

    assert not thread.is_alive(), "foreign-loop probe hung"
    assert "error" not in outcome, outcome.get("error")
    bind = outcome["value"]
    assert bind is not file_sqlite.shared
    assert isinstance(bind.pool, NullPool)


async def test_foreign_loop_session_fails_loudly_under_pytest_without_opt_in(
    file_sqlite,
):
    ownership.register_db_owner_loop()
    thread, outcome = _run_in_thread(lambda: _probe_bind_from_thread(allow=False))
    await asyncio.to_thread(thread.join, JOIN_TIMEOUT)

    assert not thread.is_alive()
    assert isinstance(outcome.get("error"), RuntimeError)
    assert "does not own it" in str(outcome["error"])


async def test_memory_and_in_memory_sqlite_are_never_routed():
    """``:memory:`` cannot be shared across connections, and Postgres pools per
    checkout: neither may take the private path, from any loop."""
    assert not ownership.shared_connection_applies("sqlite+aiosqlite:///:memory:")
    assert not ownership.shared_connection_applies("postgresql+asyncpg://u:p@h/db")
    assert ownership.needs_private_connection("sqlite+aiosqlite:///:memory:") is False

    def foreign() -> bool:
        return ownership.needs_private_connection("sqlite+aiosqlite:///:memory:")

    thread, outcome = _run_in_thread(foreign)
    thread.join(JOIN_TIMEOUT)
    assert outcome.get("value") is False


async def test_set_main_event_loop_registers_owner():
    ownership.reset_db_owner_loop()
    session_mod.set_main_event_loop()
    assert ownership.db_owner_loop() is asyncio.get_running_loop()
    ownership.reset_db_owner_loop()


async def test_otel_exporter_write_from_thread_while_owner_holds_sessions(
    file_sqlite,
):
    """Reproduction: the OTel DB exporter writes a batch from its own thread and
    loop while the owner loop is busy on the shared connection."""
    from src.models.execution_trace import ExecutionTrace
    from src.services.otel_tracing.db_exporter import KasalDBSpanExporter

    ownership.register_db_owner_loop()
    job_id = "loop-owner-otel-job"
    await _seed_execution(job_id)
    records = [
        {
            "job_id": job_id,
            "event_source": "agent",
            "event_context": f"span {i}",
            "event_type": "tool_usage",
            "output": {"content": f"out {i}"},
            "trace_metadata": {},
            "span_id": f"{i:016x}",
            "trace_id": "0" * 31 + "1",
            "parent_span_id": None,
            "span_name": "kasal.tool.execute",
            "created_at": None,
            "status_code": "OK",
            "duration_ms": 1,
        }
        for i in range(40)
    ]
    exporter = KasalDBSpanExporter(job_id=job_id)

    def write_batch() -> None:
        with ownership.allow_foreign_loop_sessions():
            exporter._write_batch(records)

    thread, _ = _run_in_thread(write_batch)
    rounds = 0
    while thread.is_alive() and rounds < 200:
        await _hold_owner_loop_busy(1)
        rounds += 1
    await asyncio.to_thread(thread.join, JOIN_TIMEOUT)
    exporter.shutdown()

    assert not thread.is_alive(), "exporter write hung"
    async with session_mod.async_session_factory() as session:
        written = await session.scalar(
            select(func.count())
            .select_from(ExecutionTrace)
            .where(ExecutionTrace.job_id == job_id)
        )
    assert written == len(records)


async def test_status_update_from_callback_thread_while_owner_busy(file_sqlite):
    """Reproduction: a run's terminal status is written from a worker thread
    (``ExecutionService._update_execution_status`` via ``create_and_run_loop``)."""
    from src.db.loop_operations import create_and_run_loop
    from src.models.execution_history import ExecutionHistory
    from src.services.execution.service import ExecutionService

    ownership.register_db_owner_loop()
    job_id = "loop-owner-status-job"
    await _seed_execution(job_id)

    def update_from_thread() -> None:
        with ownership.allow_foreign_loop_sessions():
            create_and_run_loop(
                ExecutionService._update_execution_status(job_id, "completed")
            )

    thread, outcome = _run_in_thread(update_from_thread)
    rounds = 0
    while thread.is_alive() and rounds < 200:
        await _hold_owner_loop_busy(1)
        rounds += 1
    await asyncio.to_thread(thread.join, JOIN_TIMEOUT)

    assert not thread.is_alive(), "status update hung"
    assert "error" not in outcome, outcome.get("error")
    async with session_mod.async_session_factory() as session:
        row = await session.scalar(
            select(ExecutionHistory.status).where(ExecutionHistory.job_id == job_id)
        )
    assert row == "completed"


async def test_memory_local_store_save_from_thread_while_owner_busy(
    file_sqlite, tmp_path
):
    """The memory local store has its own sqlite3 connection (not the SQLAlchemy
    shared one), so a save from a worker thread must not depend on the owner loop."""
    from src.services.memory.engine.types import MemoryRecord
    from src.services.memory.storage.local import LocalStorageBackend

    ownership.register_db_owner_loop()
    store = LocalStorageBackend(db_path=tmp_path / "memory.db")

    def save_from_thread() -> None:
        store.save([MemoryRecord(content="task output", scope="/run")])

    thread, outcome = _run_in_thread(save_from_thread)
    rounds = 0
    while thread.is_alive() and rounds < 200:
        await _hold_owner_loop_busy(1)
        rounds += 1
    await asyncio.to_thread(thread.join, JOIN_TIMEOUT)

    assert not thread.is_alive(), "memory save hung"
    assert "error" not in outcome, outcome.get("error")
    assert store.count() == 1
    store.close()
