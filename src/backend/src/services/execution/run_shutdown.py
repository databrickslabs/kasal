"""Shutdown order for runs still in flight when the app stops.

The lifespan ends by disposing the database engines. A run's parent side is a
coroutine of its own: after its child process exits it reads the child's log
file and writes ``execution_logs``. Nothing waits for that coroutine when the
app stops, so it can run after the engines are gone and fail with a closed
database. That write was skipped on purpose; logging it as an error made a
clean ``kasal run`` look broken.

Two background tasks used the database past that point too: the queued-logs
writer, which nothing stopped, and the broadcast pollers, cancelled but never
awaited. Their connections were still out when the engines closed, and the exit
logged "Exception closing connection ... CancelledError" or "Cannot operate on a
closed database".

The lifespan teardown therefore does four things, in this order:

1. ``begin_shutdown()`` first, so a log write that still fails is a debug
   line, not an error.
2. The child processes are stopped (the executors' ``shutdown``).
3. ``drain_runs()`` waits for the run tasks to finish their own writes and
   final status while the database is still open. Runs still queued or still
   running after the timeout are cancelled, which also writes their status
   before the engines close.
4. ``stop_logs_writer()`` and ``settle_background()``: the logs writer makes
   its last write and the cancelled pollers give their connections back.

``track_current_task()`` is called at the start of each run. The set holds
weak references, so a finished run is dropped without bookkeeping.
"""

from __future__ import annotations

import asyncio
import logging
import weakref
from collections.abc import Iterable
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

#: How long the teardown waits for runs to finish their own writes.
DRAIN_SECONDS = 30.0
#: How long cancelled runs get to write their final status.
CANCEL_SECONDS = 10.0

_closing = False
_runs: weakref.WeakSet[asyncio.Task[object]] = weakref.WeakSet()


def begin_shutdown() -> None:
    """Record that the app is stopping: skipped run writes are no longer errors."""
    global _closing
    _closing = True


def shutting_down() -> bool:
    return _closing


def track_current_task() -> None:
    """Register the task that runs a crew or a flow, so the teardown can wait for it."""
    task = asyncio.current_task()
    if task is not None:
        _runs.add(task)


async def drain_runs(
    timeout: float = DRAIN_SECONDS, cancel_timeout: float = CANCEL_SECONDS
) -> int:
    """Wait for tracked runs to finish; cancel the ones still going after ``timeout``.

    Call after the child processes have been stopped and before the database
    engines are disposed. Returns how many runs had to be cancelled.
    """
    current = asyncio.current_task()
    pending = {task for task in _runs if task is not current and not task.done()}
    if not pending:
        return 0
    _, still_running = await asyncio.wait(pending, timeout=timeout)
    if not still_running:
        return 0
    logger.warning(
        "%d run(s) still active %.0fs into shutdown; cancelling them so their "
        "final status is written before the database closes",
        len(still_running),
        timeout,
    )
    for task in still_running:
        task.cancel()
    await asyncio.wait(still_running, timeout=cancel_timeout)
    return len(still_running)


async def settle_background(
    tasks: Iterable[Optional[asyncio.Task[object]]], timeout: float = CANCEL_SECONDS
) -> None:
    """Wait for background tasks the teardown cancelled (the broadcast pollers) to unwind.

    Cancelling a task only asks it to stop; the query it was in still has to give its
    connection back, which takes turns of the loop. Disposed under it, the pool logged
    "Exception closing connection ... CancelledError" or "Cannot operate on a closed
    database" at exit. Call before the engines are disposed.
    """
    pending = {task for task in tasks if task is not None and not task.done()}
    if pending:
        await asyncio.wait(pending, timeout=timeout)


async def stop_logs_writer() -> None:
    """Stop the queued-logs writer, so its last write lands before the engines close.

    The run paths start it in this process (``LogWriterTask.ensure_writer_started``) and
    nothing stopped it: the loop cancelled it at exit, mid-write when a run had just ended.
    """
    from src.services.execution.logs.writer_task import LogWriterTask

    try:
        await LogWriterTask.stop_writer()
    except Exception:  # noqa: BLE001 — the teardown goes on whatever the writer does
        logger.debug("logs writer not stopped cleanly at shutdown", exc_info=True)


async def ingest_run_logs(
    execution_id: str,
    *,
    filename: str,
    default_log_dir: Path,
    group_context: object,
    logger_for_run: logging.Logger,
    executor_name: str,
    failure_level: int,
) -> None:
    """Write one run's matching log lines to ``execution_logs``.

    A failure while the app is stopping is a debug line: the database is closing
    and the write is not needed to finish the run. Every other failure is logged
    at ``failure_level`` and does not fail the run.
    """
    from src.services.execution.logs.file_ingestion import ingest_execution_log

    try:
        await ingest_execution_log(
            execution_id,
            filename=filename,
            default_log_dir=default_log_dir,
            group_context=group_context,
            logger=logger_for_run,
            executor_name=executor_name,
        )
    except Exception as error:
        if _closing:
            logger_for_run.debug(
                "[%s] logs of %s not written: shutdown closed the database (%s)",
                executor_name,
                execution_id,
                error,
            )
            return
        logger_for_run.log(
            failure_level,
            "[%s] Failed to write logs of %s from %s (non-critical): %s",
            executor_name,
            execution_id,
            filename,
            error,
            exc_info=failure_level >= logging.ERROR,
        )
