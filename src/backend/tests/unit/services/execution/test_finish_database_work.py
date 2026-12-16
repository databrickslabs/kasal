"""finish_database_work: pending tasks drain before the engines are disposed.

Disposing the SQLite engine closes the connection every session shares, so a
task still running at that moment fails its write afterwards with "Cannot
operate on a closed database". These tests pin the order and the best-effort
behaviour on a real event loop.
"""

import asyncio

from src.services.execution.subprocess_bootstrap import finish_database_work


def _new_loop():
    return asyncio.new_event_loop()


def test_late_task_finishes_before_dispose_runs():
    loop = _new_loop()
    events = []

    async def late_memory_write():
        await asyncio.sleep(0.02)
        events.append("write")

    async def dispose():
        events.append("dispose")

    loop.create_task(late_memory_write())
    try:
        finish_database_work(loop, dispose)
    finally:
        loop.close()

    assert events == ["write", "dispose"]


def test_dispose_runs_when_nothing_is_pending():
    loop = _new_loop()
    calls = []

    async def dispose():
        calls.append("dispose")

    try:
        finish_database_work(loop, dispose)
    finally:
        loop.close()

    assert calls == ["dispose"]


def test_stuck_task_is_abandoned_after_drain_timeout_and_dispose_still_runs():
    loop = _new_loop()
    calls = []

    async def never_finishes():
        await asyncio.Event().wait()

    async def dispose():
        calls.append("dispose")

    loop.create_task(never_finishes())
    try:
        finish_database_work(loop, dispose, drain_timeout=0.05)
    finally:
        loop.close()

    assert calls == ["dispose"]


def test_dispose_failure_is_swallowed():
    loop = _new_loop()

    async def dispose():
        raise RuntimeError("engine already gone")

    try:
        # Must not raise: teardown never blocks the run's result.
        finish_database_work(loop, dispose)
    finally:
        loop.close()


def test_the_logs_writer_is_stopped_and_nothing_is_left_pending(monkeypatch):
    """A crew child closed its loop under the running logs writer, and the
    interpreter printed "Task was destroyed but it is pending!"."""
    from src.services.execution.logs import writer as writer_module
    from src.services.execution.logs.writer_task import LogWriterTask

    monkeypatch.setattr(LogWriterTask, "_logs_writer_task", None)
    monkeypatch.setattr(LogWriterTask, "_shutdown_event", None)
    monkeypatch.setattr(LogWriterTask, "_writer_loop", None)
    monkeypatch.setattr(LogWriterTask, "_lock", None)
    monkeypatch.setattr(writer_module, "_logs_writer_task", None)

    ended = []

    async def fake_loop(shutdown_event):
        await shutdown_event.wait()
        ended.append("writer")

    async def fake_start(shutdown_event):
        writer_module._logs_writer_task = asyncio.create_task(fake_loop(shutdown_event))
        return writer_module._logs_writer_task

    monkeypatch.setattr(writer_module, "start_logs_writer", fake_start)
    loop = _new_loop()
    calls = []

    async def dispose():
        calls.append("dispose")

    try:
        loop.run_until_complete(LogWriterTask.ensure_writer_started())
        finish_database_work(loop, dispose, drain_timeout=0.05)
        left = [task for task in asyncio.all_tasks(loop) if not task.done()]
    finally:
        loop.close()

    assert ended == ["writer"]
    assert calls == ["dispose"]
    assert left == []


def test_a_stuck_task_is_unwound_before_the_loop_closes():
    loop = _new_loop()

    async def never_finishes():
        await asyncio.Event().wait()

    async def dispose():
        return None

    task = loop.create_task(never_finishes())
    try:
        finish_database_work(loop, dispose, drain_timeout=0.05)
    finally:
        loop.close()

    assert task.cancelled()
