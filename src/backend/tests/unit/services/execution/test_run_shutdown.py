"""Shutdown order for in-flight runs: log writes during a stop, draining the runs."""

import asyncio
import logging
from pathlib import Path

import pytest
from sqlalchemy.exc import ProgrammingError

from src.services.execution import run_shutdown
from src.services.execution.logs import file_ingestion


@pytest.fixture(autouse=True)
def not_shutting_down(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run_shutdown, "_closing", False)


def _closed_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """The write that follows the engines' disposal: sqlite reports a closed database."""

    async def fail(*_args: object, **_kwargs: object) -> None:
        raise ProgrammingError(
            "INSERT INTO execution_logs",
            {},
            Exception("Cannot operate on a closed database."),
        )

    monkeypatch.setattr(file_ingestion, "ingest_execution_log", fail)


async def _ingest(log: logging.Logger, level: int) -> None:
    await run_shutdown.ingest_run_logs(
        "exec-1",
        filename="crew.log",
        default_log_dir=Path("/nonexistent"),
        group_context=None,
        logger_for_run=log,
        executor_name="ProcessCrewExecutor",
        failure_level=level,
    )


async def _drain(seconds: float, cancel_timeout: float | None = None) -> int:
    """drain_runs with its wait window set to ``seconds``."""
    from unittest.mock import patch

    kwargs = {} if cancel_timeout is None else {"cancel_timeout": cancel_timeout}
    with patch.object(run_shutdown, "DRAIN_SECONDS", seconds):
        return await run_shutdown.drain_runs(**kwargs)


async def _settle(tasks, seconds: float) -> None:
    """settle_background with its wait window set to ``seconds``."""
    from unittest.mock import patch

    with patch.object(run_shutdown, "CANCEL_SECONDS", seconds):
        await run_shutdown.settle_background(tasks)


async def test_a_failed_write_during_a_run_is_an_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _closed_database(monkeypatch)
    log = logging.getLogger("test.run_shutdown.error")

    with caplog.at_level(logging.DEBUG, logger=log.name):
        await _ingest(log, logging.ERROR)

    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "exec-1" in errors[0].getMessage()


async def test_a_write_closed_by_shutdown_is_debug_never_an_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _closed_database(monkeypatch)
    run_shutdown.begin_shutdown()
    log = logging.getLogger("test.run_shutdown.quiet")

    with caplog.at_level(logging.DEBUG, logger=log.name):
        await _ingest(log, logging.ERROR)

    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    debug = [r for r in caplog.records if r.levelno == logging.DEBUG]
    assert len(debug) == 1
    assert "shutdown closed the database" in debug[0].getMessage()


async def test_a_successful_write_logs_nothing_extra(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def ok(*_args: object, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(file_ingestion, "ingest_execution_log", ok)
    log = logging.getLogger("test.run_shutdown.ok")

    with caplog.at_level(logging.DEBUG, logger=log.name):
        await _ingest(log, logging.ERROR)

    assert caplog.records == []


async def test_drain_waits_for_a_run_that_finishes_its_own_writes() -> None:
    finished: list[str] = []

    async def run() -> None:
        run_shutdown.track_current_task()
        await asyncio.sleep(0.05)
        finished.append("log written")

    task = asyncio.create_task(run())
    await asyncio.sleep(0)  # let the run register itself

    cancelled = await _drain(5.0, cancel_timeout=1.0)

    assert cancelled == 0
    assert finished == ["log written"]
    assert task.done() and not task.cancelled()


async def test_drain_cancels_a_run_still_going_after_the_timeout() -> None:
    cancelled_at: list[str] = []

    async def run() -> None:
        run_shutdown.track_current_task()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            cancelled_at.append("final status")
            raise

    task = asyncio.create_task(run())
    await asyncio.sleep(0)

    cancelled = await _drain(0.05, cancel_timeout=1.0)

    assert cancelled == 1
    assert cancelled_at == ["final status"]
    assert task.cancelled()


async def test_drain_with_no_runs_returns_at_once() -> None:
    assert await _drain(0.01) == 0


async def test_drain_does_not_wait_for_itself() -> None:
    run_shutdown.track_current_task()

    assert await _drain(0.01) == 0


# ── background tasks that use the database: done before the engines close ────────
#
# Live runs ended with "Exception closing connection ... CancelledError" and "Cannot operate on
# a closed database": the broadcast pollers were cancelled without being awaited, and the logs
# writer was never stopped by the app's teardown, so their connections were still in use when
# the engines were disposed (or when the loop cancelled what was left).


async def test_a_cancelled_poller_is_waited_for_until_it_has_unwound() -> None:
    unwound: list[str] = []

    async def poll() -> None:
        try:
            await asyncio.sleep(10)
        finally:
            await asyncio.sleep(
                0
            )  # returns its connection, which takes a turn of the loop
            unwound.append("connection returned")

    task = asyncio.create_task(poll())
    await asyncio.sleep(0)
    task.cancel()

    await _settle([task, None], 1.0)

    assert unwound == ["connection returned"]


async def test_the_logs_writer_is_stopped_and_a_failure_does_not_stop_the_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.services.execution.logs.writer_task import LogWriterTask

    calls: list[str] = []

    async def stop() -> None:
        calls.append("stop")
        raise RuntimeError("queue already gone")

    monkeypatch.setattr(LogWriterTask, "stop_writer", stop)

    await run_shutdown.stop_logs_writer()

    assert calls == ["stop"]


async def test_the_broadcast_services_hand_back_the_task_they_cancel() -> None:
    from src.services.execution.broadcast import ExecutionBroadcastService
    from src.services.trace.broadcast import TraceBroadcastService

    for service_class in (TraceBroadcastService, ExecutionBroadcastService):
        service = service_class()
        assert service.stop() is None  # never started
        task = asyncio.create_task(asyncio.sleep(10))
        service._task = task
        assert service.stop() is task
        await _settle([task], 1.0)
        assert task.cancelled()
