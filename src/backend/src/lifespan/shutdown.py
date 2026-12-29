"""Stopping what the lifespan started, in the order the writes need.

None of the steps below can fail the shutdown: each service's stop logs and goes
past what it cannot stop (the reason is noted at each call), so the database
engines are always disposed last, on the loop that opened them.
"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Optional

from fastapi import FastAPI

from src.core.logger import LoggerManager
from src.services.execution.cleanup import ExecutionCleanupService
from src.services.scheduling.scheduler import SchedulerService


@dataclass
class Startup:
    """What the lifespan started, so shutdown stops exactly that."""

    installed_database: bool = False
    db_initialized: bool = False
    embedding_queue_started: bool = False
    scheduler: Optional[SchedulerService] = None
    hitl_timeout_started: bool = False
    trace_broadcast_started: bool = False
    execution_broadcast_started: bool = False


def stop_broadcast_pollers(
    system_logger: logging.Logger, *, trace: bool, execution: bool
) -> list[Optional[asyncio.Task]]:
    """Cancel the trace and execution broadcast pollers that were started; returns their
    tasks, which ``stop_runs`` awaits before the engines close."""
    from src.services.execution.broadcast import execution_broadcast_service
    from src.services.trace import trace_broadcast_service

    cancelled: list[Optional[asyncio.Task]] = []
    for started, name, service in (
        (trace, "trace", trace_broadcast_service),
        (execution, "execution", execution_broadcast_service),
    ):
        if not started:
            continue
        # stop() only cancels the poller's task and hands it back.
        cancelled.append(service.stop())
        system_logger.info("%s broadcast service stopped.", name.title())
    return cancelled


async def stop_runs(
    system_logger: logging.Logger,
    cancelled_pollers: Sequence[Optional[asyncio.Task]] = (),
) -> None:
    """Stop the crew and flow runs in flight, in the order their writes need.

    1. ``begin_shutdown``: a run's log write that fails from now on is debug, not error.
    2. The per-execution process executors terminate their children, and release
       their multiprocessing queue semaphores so the resource_tracker does not
       report leaked semaphore objects at interpreter shutdown.
    3. ``drain_runs`` lets each run finish its own log write and final status
       while the database is still open; those still running are cancelled. Then
       the background work the runs started (recipe mining) finishes or is cancelled.
    4. The queued-logs writer is stopped and the cancelled broadcast pollers are
       awaited, so none of them still holds a connection when the engines close.
    """
    from src.services.agent_builder.process_executor import process_crew_executor
    from src.services.execution.run_shutdown import (
        begin_shutdown,
        drain_runs,
        settle_background,
        stop_background_work,
        stop_logs_writer,
    )
    from src.services.flow_builder.process_executor import process_flow_executor

    begin_shutdown()
    # Each executor logs a child it cannot terminate and goes on to the next.
    process_crew_executor.shutdown(wait=True)
    process_flow_executor.shutdown(wait=True)
    system_logger.info("Process executors shut down successfully.")
    # drain_runs only waits and cancels; it reports how many it cancelled.
    cancelled = await drain_runs()
    if cancelled:
        system_logger.info("Cancelled %d run(s) at shutdown", cancelled)
    # What the runs started as they ended (recipe mining), before the database closes.
    await stop_background_work()
    await stop_logs_writer()
    await settle_background(cancelled_pollers)


async def release_shared_resources(system_logger: logging.Logger) -> None:
    """Dispose the database engines, then close the shared aiohttp sessions (embeddings,
    Vector Search), both on the loop that opened them. Left open, the sessions are reported
    as "Unclosed client session" when the process exits."""
    from src.db.session import dispose_engines
    from src.utils.aiohttp_session import close_shared_sessions

    # Both log an engine or a session that will not close, and go on.
    await dispose_engines()
    system_logger.info("Database engines disposed successfully.")
    await close_shared_sessions()


async def stop_trigger_queue(app: FastAPI, system_logger: logging.Logger) -> None:
    """Stop the event-trigger consumer loop first: it must not claim new rows
    while the executors are shutting down."""
    _tq_task = getattr(app.state, "trigger_queue_task", None)
    if _tq_task is not None:
        _tq_task.cancel()
        try:
            await _tq_task
        except asyncio.CancelledError:
            pass  # the cancel above is what we asked for
        except Exception:
            system_logger.exception("Trigger queue task failed during shutdown")


async def _clean_up_running_jobs(system_logger: logging.Logger) -> None:
    system_logger.info("Application shutting down, cleaning up running jobs...")
    # Never raises: a failed cleanup is logged there and reports 0.
    cleaned_jobs = await ExecutionCleanupService.cleanup_stale_jobs_on_startup()
    if cleaned_jobs > 0:
        system_logger.info("Cleaned up %s running jobs during shutdown", cleaned_jobs)


async def _stop_services(state: Startup, system_logger: logging.Logger) -> None:
    """Stop the HITL timeout service, the embedding queue and the scheduler, if started.

    Each stop waits for its own background task, which logs its own failures.
    """
    if state.hitl_timeout_started:
        system_logger.info("Stopping HITL timeout service...")
        from src.services.hitl.timeout import stop_hitl_timeout_service

        await stop_hitl_timeout_service()
        system_logger.info("HITL timeout service stopped successfully.")

    if state.embedding_queue_started:
        system_logger.info("Stopping embedding queue service...")
        from src.services.knowledge.embedding_queue import embedding_queue

        # Flush any remaining items before stopping
        await embedding_queue._flush_queue()
        await embedding_queue.stop()
        system_logger.info("Embedding queue service stopped successfully.")

    if state.scheduler:
        system_logger.info("Shutting down scheduler...")
        await state.scheduler.shutdown()
        system_logger.info("Scheduler shut down successfully.")


async def shut_down(
    state: Startup, logger_manager: LoggerManager, system_logger: logging.Logger
) -> None:
    """Stop what startup started, in the order the writes need."""
    # Clean up running jobs during shutdown
    if state.db_initialized:
        await _clean_up_running_jobs(system_logger)

    # The broadcast pollers, if started; awaited before the engines close (stop_runs).
    cancelled_pollers = stop_broadcast_pollers(
        system_logger,
        trace=state.trace_broadcast_started,
        execution=state.execution_broadcast_started,
    )
    await _stop_services(state, system_logger)

    # Stop the runs: children first, then their own writes, before the database closes.
    await stop_runs(system_logger, cancelled_pollers)

    # Flush pending OTel App Telemetry logs; a failed provider shutdown is logged there.
    logger_manager.shutdown_otel_app_telemetry()

    # Dispose database engines before event loop shuts down to prevent asyncpg loop mismatch
    await release_shared_resources(system_logger)

    system_logger.info("Application shutdown complete.")
