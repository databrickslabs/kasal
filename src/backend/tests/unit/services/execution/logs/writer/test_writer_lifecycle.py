"""start_logs_writer and stop_logs_writer: task lifecycle and bounded shutdown."""

import asyncio
from queue import Empty, Full
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.logs.writer import (
    logs_writer_loop,
    start_logs_writer,
    stop_logs_writer,
)

from .support import SLEEP_PATCH, stop_with


class TestStartLogsWriter:
    """Tests for start_logs_writer module-level function."""

    @pytest.fixture(autouse=True)
    def _reset_global(self):
        """Reset the global _logs_writer_task before and after each test."""
        import src.services.execution.logs.writer as mod

        original = mod._logs_writer_task
        mod._logs_writer_task = None
        yield
        mod._logs_writer_task = original

    @pytest.mark.asyncio
    async def test_start_creates_new_task_when_none(self):
        shutdown = asyncio.Event()
        shutdown.set()  # immediately stop

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            return_value=mock_queue,
        ):
            task = await start_logs_writer(shutdown)

        assert task is not None
        # Wait for the task to complete (it should since shutdown is set)
        await task
        assert task.done()

    @pytest.mark.asyncio
    async def test_start_returns_existing_running_task(self):
        import src.services.execution.logs.writer as mod

        # Create a mock task that is not done
        mock_task = MagicMock()
        mock_task.done.return_value = False
        mod._logs_writer_task = mock_task

        shutdown = asyncio.Event()
        result = await start_logs_writer(shutdown)

        assert result is mock_task

    @pytest.mark.asyncio
    async def test_start_replaces_done_task(self):
        import src.services.execution.logs.writer as mod

        # Create a mock task that is done
        mock_task = MagicMock()
        mock_task.done.return_value = True
        mod._logs_writer_task = mock_task

        shutdown = asyncio.Event()
        shutdown.set()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            return_value=mock_queue,
        ):
            result = await start_logs_writer(shutdown)

        assert result is not mock_task
        await result


class TestStopLogsWriter:
    """Tests for stop_logs_writer module-level function."""

    @pytest.fixture(autouse=True)
    def _reset_global(self):
        import src.services.execution.logs.writer as mod

        original = mod._logs_writer_task
        mod._logs_writer_task = None
        yield
        mod._logs_writer_task = original

    @pytest.mark.asyncio
    async def test_stop_when_no_task(self):
        result = await stop_logs_writer()
        assert result is True

    @pytest.mark.asyncio
    async def test_stop_when_task_already_done(self):
        import src.services.execution.logs.writer as mod

        mock_task = MagicMock()
        mock_task.done.return_value = True
        mod._logs_writer_task = mock_task

        result = await stop_logs_writer()
        assert result is True

    @pytest.mark.asyncio
    async def test_stop_graceful_shutdown(self):
        """Task finishes within timeout -> graceful stop."""
        import src.services.execution.logs.writer as mod

        shutdown = asyncio.Event()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0
        mock_queue.get_nowait.side_effect = Empty()

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            # Start the loop (not yet shutting down)
            task = asyncio.create_task(logs_writer_loop(shutdown))
            mod._logs_writer_task = task
            await asyncio.sleep(0)  # yield so task starts running

            # Signal shutdown; the loop will see it on next iteration
            shutdown.set()

            result = await stop_with(2.0)

        assert result is True
        assert mod._logs_writer_task is None

    @pytest.mark.asyncio
    async def test_stop_timeout_cancels_task(self):
        """Task does not finish within timeout -> force cancel."""
        import src.services.execution.logs.writer as mod

        # Create a task that will never finish on its own
        never_done = asyncio.Future()

        async def hang_forever():
            await never_done

        task = asyncio.create_task(hang_forever())
        mod._logs_writer_task = task

        mock_queue = MagicMock()
        mock_queue.put_nowait = MagicMock()

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            return_value=mock_queue,
        ):
            result = await stop_with(0.05)

        assert result is True
        assert mod._logs_writer_task is None

    @pytest.mark.asyncio
    async def test_stop_queue_full_on_shutdown_signal(self):
        """When the queue is full, put_nowait raises Full but shutdown continues."""
        import src.services.execution.logs.writer as mod

        shutdown = asyncio.Event()
        shutdown.set()

        mock_queue_obj = MagicMock()
        mock_queue_obj.qsize.return_value = 0

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            return_value=mock_queue_obj,
        ):
            task = asyncio.create_task(logs_writer_loop(shutdown))
            mod._logs_writer_task = task
            await task

        # Now make get_job_output_queue return a full queue
        full_queue = MagicMock()
        full_queue.put_nowait.side_effect = Full("full")

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            return_value=full_queue,
        ):
            result = await stop_with(2.0)

        assert result is True

    @pytest.mark.asyncio
    async def test_stop_handles_unexpected_exception(self):
        """When an unexpected exception occurs during stop, returns False."""
        import src.services.execution.logs.writer as mod

        mock_task = MagicMock()
        mock_task.done.return_value = False
        mod._logs_writer_task = mock_task

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            side_effect=RuntimeError("totally broken"),
        ):
            result = await stop_logs_writer()

        assert result is False
