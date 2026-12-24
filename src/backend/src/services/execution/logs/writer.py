"""
Service for managing execution logs.

This module provides functionality for storing and retrieving execution logs
from the database, and managing the background log writer task.
"""

import asyncio
from datetime import datetime
from queue import Empty
from typing import List, Optional, Union, cast

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.models.execution_logs import ExecutionLog
from src.repositories.execution_logs_repository import ExecutionLogsRepository
from src.schemas.execution_logs import ExecutionLogResponse
from src.services.execution.logs.queue import get_job_output_queue
from src.utils.user_context import GroupContext

# Get logger from the centralized logging system
logger = LoggerManager.get_instance().system

# Singleton instance of the logs writer task
_logs_writer_task: Optional[asyncio.Task] = None

# How long stop_logs_writer waits for the writer's last write before cancelling it.
LOGS_WRITER_STOP_SECONDS = 5.0


class ExecutionLogsService:
    """
    Service for managing execution logs.

    This service handles:
    - Storing and retrieving execution logs from the database
    """

    def __init__(self, session: AsyncSession):
        """Initialize the execution logs service.

        Args:
            session: Database session for dependency injection
        """
        self.session = session
        self.repository = ExecutionLogsRepository(session)

    async def create_execution_log(
        self,
        execution_id: str,
        content: str,
        timestamp: Optional[datetime] = None,
        group_context: Optional[GroupContext] = None,
    ) -> bool:
        """
        Create a new execution log entry via the repository layer.

        Args:
            execution_id: ID of the execution to log for
            content: The log message content
            timestamp: Optional timestamp for the log entry (defaults to current time)
            group_context: Optional group context for multi-group isolation

        Returns:
            bool: True if log was created successfully, False otherwise
        """
        try:
            logger.debug(
                f"[create_execution_log] Creating log for execution {execution_id}"
            )

            # Use the repository to create the log with injected session
            await self.repository.create_log(
                execution_id=execution_id,
                content=content,
                timestamp=timestamp or datetime.now(),
                group_id=group_context.primary_group_id if group_context else None,
                group_email=group_context.group_email if group_context else None,
            )

            logger.debug(
                f"[create_execution_log] Successfully created log for execution {execution_id}"
            )
            return True
        except Exception as e:
            logger.error(
                f"[create_execution_log] Error creating log for execution {execution_id}: {e}"
            )
            logger.error("[create_execution_log] Exception details:", exc_info=True)
            return False

    async def write_log(
        self,
        execution_id: str,
        content: str,
        timestamp: Union[datetime, str, None] = None,
        group_id: Optional[str] = None,
        group_email: Optional[str] = None,
        flush: bool = True,
    ) -> ExecutionLog:
        """Write one log line with explicit group STAMPS rather than a context.

        :meth:`create_execution_log` takes a ``GroupContext``; the crew and flow
        post-subprocess flushes have neither — they replay buffered rows that already
        carry their ``group_id``/``group_email``. They used to construct
        ``ExecutionLogsRepository`` directly for this, which is how a caller in
        another domain ends up owning a write.

        ``flush=False`` leaves the row pending until the caller's commit, so a
        caller writing many lines pays one round trip, not one per line.
        """
        return await self.repository.create_log(
            execution_id=execution_id,
            content=content,
            timestamp=timestamp,
            group_id=group_id,
            group_email=group_email,
            flush=flush,
        )

    async def get_execution_logs(
        self, execution_id: str, limit: int = 1000, offset: int = 0
    ) -> List[ExecutionLogResponse]:
        """
        Fetch historical execution logs from the database.

        Args:
            execution_id: ID of the execution to fetch logs for
            limit: Maximum number of logs to fetch
            offset: Number of logs to skip

        Returns:
            List of execution log responses
        """
        logs = await self.repository.get_logs_by_execution_id(
            execution_id=execution_id, limit=limit, offset=offset
        )

        return [
            ExecutionLogResponse(
                content=log.content, timestamp=log.timestamp.isoformat()
            )
            for log in logs
        ]

    async def get_execution_logs_by_group(
        self,
        execution_id: str,
        group_context: GroupContext,
        limit: int = 1000,
        offset: int = 0,
    ) -> List[ExecutionLogResponse]:
        """
        Fetch historical execution logs from the database filtered by group.

        Args:
            execution_id: ID of the execution to fetch logs for
            group_context: Group context for filtering
            limit: Maximum number of logs to fetch
            offset: Number of logs to skip

        Returns:
            List of execution log responses for the group
        """
        # First verify the execution belongs to the user's group
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        # Get group IDs from context for filtering
        group_ids = (
            group_context.group_ids
            if group_context and group_context.primary_group_id
            else None
        )

        # Check if the execution exists and the user has access to it
        execution_history_repo = ExecutionHistoryRepository(self.session)
        execution = await execution_history_repo.get_execution_by_job_id(
            execution_id, group_ids=group_ids  # execution_id is actually the job_id
        )

        if not execution:
            # Either doesn't exist or user doesn't have access
            logger.warning(
                f"Execution {execution_id} not found or access denied for group {group_context.primary_group_id if group_context else 'None'}"
            )
            return []  # Return empty list instead of raising error for consistency

        if not group_context.primary_group_id:
            # If no group context but execution exists, this might be a single-tenant deployment
            # Still check ownership for security
            logger.warning(f"No group context provided for execution {execution_id}")
            return []  # Deny access when no group context in multi-tenant mode
        else:
            # Use group-aware filtering when group context is available
            logs = await self.repository.get_logs_by_execution_id(
                execution_id=execution_id,
                limit=limit,
                offset=offset,
                newest_first=True,
                group_ids=group_context.group_ids,
            )

        return [
            ExecutionLogResponse(
                content=log.content, timestamp=log.timestamp.isoformat()
            )
            for log in logs
        ]

    async def count_logs(self, execution_id: str) -> int:
        """
        Count logs for a specific execution.

        Args:
            execution_id: ID of the execution to count logs for

        Returns:
            Number of logs
        """
        return await self.repository.count_by_execution_id(execution_id)

    async def delete_logs(self, execution_id: str) -> int:
        """
        Delete all logs for a specific execution.

        Args:
            execution_id: ID of the execution to delete logs for

        Returns:
            Number of deleted logs
        """
        return await self.repository.delete_by_execution_id(execution_id)

    async def delete_by_execution_id(self, execution_id: str) -> int:
        """
        Delete all logs for a specific execution (alias for delete_logs).

        Args:
            execution_id: ID of the execution to delete logs for

        Returns:
            Number of deleted logs
        """
        return await self.delete_logs(execution_id)

    async def delete_all_logs(self) -> int:
        """
        Delete all logs from the database.

        Returns:
            Number of deleted logs
        """
        return await self.repository.delete_all()


# --- Logs Writer Functions ---


async def logs_writer_loop(shutdown_event: asyncio.Event) -> None:
    """
    Background task that reads from the job output queue and writes logs to the database.

    Args:
        shutdown_event: Event to signal shutdown
    """
    try:
        logger.info("[logs_writer_loop] Logs writer task started.")

        # Get job output queue
        queue = get_job_output_queue()
        logger.debug(
            f"[logs_writer_loop] Queue retrieved. Initial approximate size: {queue.qsize()}"
        )

        batch_count = 0
        total_log_count = 0
        empty_count = 0  # Count consecutive empty queue occurrences

        while not shutdown_event.is_set():
            # Drain a batch of logs WITHOUT ever blocking the event loop. The
            # previous queue.get(block=True, timeout=0.1) was a synchronous wait
            # on a threading Queue inside this async task — it stalled every
            # coroutine in the API process (all requests, all pollers) for up to
            # 100ms per cycle whenever the writer was alive.
            batch = []
            batch_target_size = 100  # Drain up to this many at once

            try:
                # Try to collect a batch of logs
                for _ in range(batch_target_size):
                    try:
                        # Log queue status periodically
                        if _ == 0:
                            logger.debug(
                                f"[logs_writer_loop] Waiting for logs... Queue size: ~{queue.qsize()}"
                            )

                        # Never block: chatty producers refill the queue between
                        # cycles, and the empty-queue path sleeps asynchronously.
                        log_data = queue.get_nowait()

                        # Check if this is the shutdown signal (None)
                        if log_data is None:
                            logger.debug(
                                "[logs_writer_loop] Received shutdown signal (None) in queue."
                            )
                            continue

                        batch.append(log_data)
                        queue.task_done()
                        empty_count = 0  # Reset empty count when we get an item
                    except Empty:
                        # Queue is empty, break out of the batch collection loop
                        empty_count += 1
                        if (
                            empty_count % 100 == 0
                        ):  # Log every 100 consecutive empty checks
                            logger.debug(
                                f"[logs_writer_loop] Queue empty for {empty_count} consecutive checks"
                            )
                        break

                # If we collected any logs, process them
                if batch:
                    batch_count += 1
                    total_log_count += len(batch)

                    # Log batch processing
                    logger.debug(
                        f"[logs_writer_loop] Processing batch #{batch_count} with {len(batch)} logs. Total processed: {total_log_count}"
                    )

                    # Process the entire batch inside ONE session to avoid
                    # per-log connection overhead (critical for Lakebase).
                    failures = 0
                    from src.db.database_router import get_smart_db_session

                    try:
                        async for session in get_smart_db_session():
                            repo = ExecutionLogsRepository(session)
                            for idx, log_data in enumerate(batch):
                                try:
                                    job_id = log_data.get("job_id", "unknown")
                                    content = log_data.get("content", "")
                                    timestamp = log_data.get(
                                        "timestamp", datetime.now()
                                    )
                                    group_id = log_data.get("group_id")
                                    group_email = log_data.get("group_email")

                                    await repo.create_log(
                                        execution_id=job_id,
                                        content=content,
                                        timestamp=timestamp,
                                        group_id=group_id,
                                        group_email=group_email,
                                        flush=False,
                                    )
                                except Exception as e:
                                    logger.error(
                                        f"[logs_writer_loop] Error adding log {idx+1}/{len(batch)}: {e}"
                                    )
                                    failures += 1
                            # Single commit for the whole batch
                            await session.commit()
                    except Exception as e:
                        logger.error(
                            f"[logs_writer_loop] Batch session error: {e}",
                            exc_info=True,
                        )
                        failures = len(batch)

                    if failures > 0:
                        logger.warning(
                            f"[logs_writer_loop] Batch #{batch_count} processed with {failures}/{len(batch)} failures."
                        )
                    else:
                        logger.debug(
                            f"[logs_writer_loop] Batch #{batch_count} processed successfully."
                        )

                # If no logs were collected, sleep briefly to avoid CPU spinning
                else:
                    await asyncio.sleep(0.5)

            except Exception as e:
                logger.error(
                    f"[logs_writer_loop] Batch processing error: {e}", exc_info=True
                )
                # Sleep to avoid rapid retry on persistent errors
                await asyncio.sleep(1)

        logger.info(
            "[logs_writer_loop] Shutdown event received, exiting logs writer loop."
        )

    except asyncio.CancelledError:
        logger.warning("[logs_writer_loop] Logs writer task cancelled.")
    except Exception as e:
        logger.critical(
            f"[logs_writer_loop] Unhandled exception in logs writer loop: {e}",
            exc_info=True,
        )
    finally:
        logger.info("[logs_writer_loop] Logs writer task stopped.")


async def start_logs_writer(shutdown_event: asyncio.Event) -> asyncio.Task:
    """
    Start the logs writer loop if it hasn't been started yet.

    Args:
        shutdown_event: Event to signal shutdown

    Returns:
        The writer task
    """
    global _logs_writer_task

    if _logs_writer_task is None or _logs_writer_task.done():
        logger.info("[start_logs_writer] Starting logs writer task...")
        _logs_writer_task = asyncio.create_task(logs_writer_loop(shutdown_event))
        logger.info("[start_logs_writer] Logs writer task started.")
    else:
        logger.debug("[start_logs_writer] Logs writer task already running.")

    return _logs_writer_task


async def stop_logs_writer() -> bool:
    """
    Stop the logs writer task.

    Waits up to ``LOGS_WRITER_STOP_SECONDS`` for the writer's last write, then cancels it.

    Returns:
        True if stopped successfully, False otherwise
    """
    global _logs_writer_task

    if _logs_writer_task is None or _logs_writer_task.done():
        logger.debug(
            "[stop_logs_writer] Logs writer task not running or already stopped."
        )
        return True

    logger.info("[stop_logs_writer] Stopping logs writer task...")
    try:
        # Add None to logs queue to help unblock queue.get()
        try:
            from queue import Full

            logs_queue = get_job_output_queue()
            logs_queue.put_nowait(None)
        except Full:
            logger.warning(
                "[stop_logs_writer] Logs queue full, writer might take longer to stop."
            )

        # Wait for task to complete
        async with asyncio.timeout(LOGS_WRITER_STOP_SECONDS):
            await _logs_writer_task
        logger.info("[stop_logs_writer] Logs writer task stopped gracefully.")
        _logs_writer_task = None
        return True
    except asyncio.TimeoutError:
        logger.warning(
            "[stop_logs_writer] Logs writer task did not stop in time, cancelling."
        )
        cast(asyncio.Task, _logs_writer_task).cancel()
        try:
            await cast(asyncio.Task, _logs_writer_task)
        except asyncio.CancelledError:
            pass
        _logs_writer_task = None
        return True
    except Exception as e:
        logger.error(
            f"[stop_logs_writer] Error stopping logs writer task: {e}", exc_info=True
        )
        return False
