"""Shutdown order for runs still in flight when the app stops.

The lifespan ends by disposing the database engines. A run's parent side is a
coroutine of its own: after its child process exits it reads the child's log
file and writes ``execution_logs``. Nothing waits for that coroutine when the
app stops, so it can run after the engines are gone and fail with a closed
database. That write was skipped on purpose; logging it as an error made a
clean ``kasal run`` look broken.

The lifespan teardown therefore does three things, in this order:

1. ``begin_shutdown()`` first, so a log write that still fails is a debug
   line, not an error.
2. The child processes are stopped (the executors' ``shutdown``).
3. ``drain_runs()`` waits for the run tasks to finish their own writes and
   final status while the database is still open. Runs still queued or still
   running after the timeout are cancelled, which also writes their status
   before the engines close.

``track_current_task()`` is called at the start of each run. The set holds
weak references, so a finished run is dropped without bookkeeping.
"""

from __future__ import annotations

import asyncio
import logging
import weakref
from pathlib import Path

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
