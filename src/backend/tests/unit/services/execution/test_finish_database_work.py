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
