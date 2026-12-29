"""logs_writer_loop: batching, shutdown signals and error recovery."""

import asyncio
from datetime import datetime
from queue import Empty
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.logs.writer import logs_writer_loop

from .support import SESSION_FACTORY_PATCH, SLEEP_PATCH, make_session_factory_mock


class TestLogsWriterLoop:
    """Tests for the logs_writer_loop background coroutine."""

    @pytest.mark.asyncio
    async def test_exits_when_shutdown_event_is_set(self):
        """Loop should exit promptly when the shutdown event is already set."""
        shutdown = asyncio.Event()
        shutdown.set()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            return_value=mock_queue,
        ):
            await logs_writer_loop(shutdown)

        # If we reach here the loop exited -- success

    @pytest.mark.asyncio
    async def test_processes_single_log_batch(self):
        """Loop should read items from the queue and write them to the database."""
        shutdown = asyncio.Event()

        log_data = {
            "job_id": "job-1",
            "content": "hello",
            "timestamp": datetime(2024, 1, 1),
        }

        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return log_data
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 1
        mock_queue.get_nowait.side_effect = side_effect

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
            patch(
                SESSION_FACTORY_PATCH,
                make_session_factory_mock(mock_session),
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        mock_repo.create_log.assert_awaited()
        create_kwargs = mock_repo.create_log.call_args.kwargs
        assert create_kwargs["execution_id"] == "job-1"
        assert create_kwargs["content"] == "hello"
        mock_session.commit.assert_awaited()

    @pytest.mark.asyncio
    async def test_handles_none_shutdown_signal_in_queue(self):
        """None items in the queue are treated as shutdown signals and skipped."""
        shutdown = asyncio.Event()

        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return None  # shutdown signal
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0
        mock_queue.get_nowait.side_effect = side_effect

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        # task_done should NOT be called for None items (they are just continued)
        mock_queue.task_done.assert_not_called()

    @pytest.mark.asyncio
    async def test_handles_db_error_during_log_creation(self):
        """When create_log raises, the error is caught, session is rolled back."""
        shutdown = asyncio.Event()

        log_data = {
            "job_id": "job-err",
            "content": "will fail",
            "timestamp": datetime.now(),
        }

        call_count = 0

        def queue_side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return log_data
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 1
        mock_queue.get_nowait.side_effect = queue_side_effect

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(side_effect=RuntimeError("db error"))

        async def _fake_smart_session():
            yield mock_session

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
            patch(
                "src.db.database_router.get_smart_db_session",
                _fake_smart_session,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            # Should NOT raise
            await logs_writer_loop(shutdown)

        # With batch processing, individual create_log errors are caught
        # and the session is committed (with whatever succeeded).
        mock_session.commit.assert_awaited()

    @pytest.mark.asyncio
    async def test_handles_cancellation(self):
        """CancelledError should be caught gracefully."""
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
            task = asyncio.create_task(logs_writer_loop(shutdown))
            await asyncio.sleep(0)  # yield to let the task start
            task.cancel()
            # Should not raise
            try:
                await task
            except asyncio.CancelledError:
                pass  # acceptable

    @pytest.mark.asyncio
    async def test_calls_sleep_when_queue_empty(self):
        """When the queue is empty, the loop calls asyncio.sleep to avoid CPU spinning."""
        shutdown = asyncio.Event()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0
        mock_queue.get_nowait.side_effect = Empty()

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock) as mock_sleep,
        ):
            call_count = 0

            async def sleep_side_effect(t):
                nonlocal call_count
                call_count += 1
                if call_count >= 2:
                    shutdown.set()

            mock_sleep.side_effect = sleep_side_effect

            await logs_writer_loop(shutdown)

        # asyncio.sleep should have been called with 0.5 at least once
        calls = [c for c in mock_sleep.call_args_list if c.args[0] == 0.5]
        assert len(calls) >= 1

    @pytest.mark.asyncio
    async def test_uses_default_timestamp_when_missing(self):
        """If log_data has no timestamp, datetime.now() is used as default."""
        shutdown = asyncio.Event()

        log_data = {"job_id": "job-no-ts", "content": "no ts"}

        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return log_data
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 1
        mock_queue.get_nowait.side_effect = side_effect

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
            patch(
                SESSION_FACTORY_PATCH,
                make_session_factory_mock(mock_session),
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        create_kwargs = mock_repo.create_log.call_args.kwargs
        assert isinstance(create_kwargs["timestamp"], datetime)

    @pytest.mark.asyncio
    async def test_never_blocks_the_event_loop_with_sync_queue_get(self):
        """Regression: the writer must drain with get_nowait(), never the
        blocking queue.get(block=True, timeout=...) — that synchronous wait on a
        threading Queue stalled the whole event loop (~100ms/cycle) for every
        concurrent request while a run was active."""
        shutdown = asyncio.Event()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0

        def side_effect():
            shutdown.set()
            raise Empty()

        mock_queue.get_nowait.side_effect = side_effect

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        mock_queue.get.assert_not_called()
        mock_queue.get_nowait.assert_called()

    @pytest.mark.asyncio
    async def test_batch_processing_error_calls_sleep_one_second(self):
        """When the outer batch try/except catches an error it should sleep 1s."""
        shutdown = asyncio.Event()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0
        # Raise an unexpected error during batch collection
        mock_queue.get_nowait.side_effect = RuntimeError("unexpected batch error")

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                SLEEP_PATCH,
                new_callable=AsyncMock,
            ) as mock_sleep,
        ):
            call_count = 0

            async def sleep_side_effect(t):
                nonlocal call_count
                call_count += 1
                if call_count >= 2:
                    shutdown.set()

            mock_sleep.side_effect = sleep_side_effect

            await logs_writer_loop(shutdown)

        # asyncio.sleep should have been called with 1 (the error-recovery sleep)
        calls = [c for c in mock_sleep.call_args_list if c.args[0] == 1]
        assert len(calls) >= 1

    @pytest.mark.asyncio
    async def test_processes_multiple_items_in_batch(self):
        """Verifies that up to batch_target_size items are collected in one batch."""
        shutdown = asyncio.Event()

        items = [
            {"job_id": f"job-{i}", "content": f"msg {i}", "timestamp": datetime.now()}
            for i in range(3)
        ]
        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count <= 3:
                return items[call_count - 1]
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 3
        mock_queue.get_nowait.side_effect = side_effect

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
            patch(
                SESSION_FACTORY_PATCH,
                make_session_factory_mock(mock_session),
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        assert mock_repo.create_log.await_count == 3
        assert mock_queue.task_done.call_count == 3

    @pytest.mark.asyncio
    async def test_log_data_with_unknown_job_id_defaults(self):
        """If job_id is missing from log_data it defaults to 'unknown'."""
        shutdown = asyncio.Event()

        log_data = {"content": "no job id", "timestamp": datetime.now()}

        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return log_data
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 1
        mock_queue.get_nowait.side_effect = side_effect

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
            patch(
                SESSION_FACTORY_PATCH,
                make_session_factory_mock(mock_session),
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        create_kwargs = mock_repo.create_log.call_args.kwargs
        assert create_kwargs["execution_id"] == "unknown"

    @pytest.mark.asyncio
    async def test_unhandled_exception_in_loop(self):
        """A critical exception before the while loop should be caught in the outer try."""
        shutdown = asyncio.Event()

        with patch(
            "src.services.execution.logs.writer.get_job_output_queue",
            side_effect=RuntimeError("fatal"),
        ):
            # Should NOT propagate
            await logs_writer_loop(shutdown)

    @pytest.mark.asyncio
    async def test_exception_during_individual_log_processing(self):
        """An exception when processing a single log item should increment failures."""
        shutdown = asyncio.Event()

        log_data = {
            "job_id": "job-inner-err",
            "content": "bad",
            "timestamp": datetime.now(),
        }

        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return log_data
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 1
        mock_queue.get_nowait.side_effect = side_effect

        # Make get_smart_db_session raise before yielding
        async def _broken_session():
            raise RuntimeError("session error")
            yield  # Make this an async generator.

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(SESSION_FACTORY_PATCH, _broken_session),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            # Should not raise
            await logs_writer_loop(shutdown)

    @pytest.mark.asyncio
    async def test_log_data_with_empty_content(self):
        """Log data with empty content should still be processed normally."""
        shutdown = asyncio.Event()

        log_data = {"job_id": "job-empty", "content": "", "timestamp": datetime.now()}
        call_count = 0

        def side_effect():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return log_data
            shutdown.set()
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 1
        mock_queue.get_nowait.side_effect = side_effect

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
            patch(
                SESSION_FACTORY_PATCH,
                make_session_factory_mock(mock_session),
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        create_kwargs = mock_repo.create_log.call_args.kwargs
        assert create_kwargs["content"] == ""
