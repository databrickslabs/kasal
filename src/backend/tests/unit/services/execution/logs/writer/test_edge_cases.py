"""Edge cases across the log service and the writer loop."""

import asyncio
from datetime import datetime
from queue import Empty, Full
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.logs.writer import ExecutionLogsService, logs_writer_loop
from src.utils.user_context import GroupContext

from .support import HIST_REPO_PATCH, SLEEP_PATCH, make_log, stop_with


class TestEdgeCases:
    """Miscellaneous edge-case coverage."""

    @pytest.mark.asyncio
    async def test_get_execution_logs_single_log(self):
        mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            mock_repo = repo_cls.return_value
            mock_repo.get_logs_by_execution_id = AsyncMock(
                return_value=[make_log("only")]
            )
            service = ExecutionLogsService(mock_session)

        result = await service.get_execution_logs("exec-1")
        assert len(result) == 1
        assert result[0].content == "only"

    @pytest.mark.asyncio
    async def test_create_log_none_group_context(self):
        mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            mock_repo = repo_cls.return_value
            mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))
            service = ExecutionLogsService(mock_session)

        result = await service.create_execution_log("e1", "c", group_context=None)
        assert result is True
        kw = mock_repo.create_log.call_args.kwargs
        assert kw["group_id"] is None
        assert kw["group_email"] is None

    @pytest.mark.asyncio
    async def test_delete_by_execution_id_calls_delete_logs(self):
        """Ensure delete_by_execution_id is truly an alias that calls delete_logs."""
        mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            mock_repo = repo_cls.return_value
            mock_repo.delete_by_execution_id = AsyncMock(return_value=3)
            service = ExecutionLogsService(mock_session)

        # Spy on delete_logs
        with patch.object(service, "delete_logs", wraps=service.delete_logs) as spy:
            result = await service.delete_by_execution_id("exec-alias")
            spy.assert_awaited_once_with("exec-alias")
        assert result == 3

    @pytest.mark.asyncio
    async def test_get_logs_by_group_with_group_context_no_group_ids(self):
        """GroupContext with group_ids=None and primary_group_id=None."""
        mock_session = AsyncMock()
        with patch("src.services.execution.logs.writer.ExecutionLogsRepository"):
            service = ExecutionLogsService(mock_session)

        gc = GroupContext(group_ids=None, group_email="a@b.com", email_domain="b.com")

        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(return_value=None)
            result = await service.get_execution_logs_by_group("exec-1", gc)

        assert result == []

    @pytest.mark.asyncio
    async def test_logs_writer_loop_consecutive_empty_count_logging(self):
        """Verify the empty_count logic triggers debug logging at multiples of 100."""
        shutdown = asyncio.Event()
        empty_call_count = 0

        def side_effect():
            nonlocal empty_call_count
            empty_call_count += 1
            raise Empty()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0
        mock_queue.get_nowait.side_effect = side_effect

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
            iter_count = 0

            async def original_sleep(t):
                nonlocal iter_count
                iter_count += 1
                # Run enough iterations to hit empty_count % 100 == 0 (line 252)
                if iter_count >= 105:
                    shutdown.set()

            mock_sleep.side_effect = original_sleep

            await logs_writer_loop(shutdown)

        # Must have iterated enough to trigger the % 100 logging branch
        assert empty_call_count >= 100

    @pytest.mark.asyncio
    async def test_count_logs_returns_zero(self):
        """count_logs should propagate zero count correctly."""
        mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            mock_repo = repo_cls.return_value
            mock_repo.count_by_execution_id = AsyncMock(return_value=0)
            service = ExecutionLogsService(mock_session)

        result = await service.count_logs("nonexistent-exec")
        assert result == 0

    @pytest.mark.asyncio
    async def test_delete_all_logs_returns_zero_when_empty(self):
        """delete_all_logs should return 0 when there are no logs."""
        mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            mock_repo = repo_cls.return_value
            mock_repo.delete_all = AsyncMock(return_value=0)
            service = ExecutionLogsService(mock_session)

        result = await service.delete_all_logs()
        assert result == 0

    @pytest.mark.asyncio
    async def test_get_execution_logs_by_group_execution_exists_no_group_empty_ids(
        self,
    ):
        """When execution exists but group_ids is empty list, access is denied."""
        mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            mock_repo = repo_cls.return_value
            mock_repo.get_logs_by_execution_id = AsyncMock(return_value=[])
            service = ExecutionLogsService(mock_session)

        # group_ids=[] means primary_group_id is None (empty list)
        gc = GroupContext(
            group_ids=[], group_email="u@example.com", email_domain="example.com"
        )
        execution_mock = SimpleNamespace(id=1, job_id="exec-1")

        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(
                return_value=execution_mock
            )
            result = await service.get_execution_logs_by_group("exec-1", gc)

        # Should return empty because primary_group_id is None
        assert result == []
        mock_repo.get_logs_by_execution_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_batch_session_error_covers_outer_except(self):
        """When get_smart_db_session itself raises, the outer except (lines 290-292) is hit."""
        shutdown = asyncio.Event()

        log_data = {
            "job_id": "job-sess",
            "content": "data",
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

        async def _broken_smart_session():
            raise RuntimeError("connection refused")
            yield  # Make this an async generator.

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(
                "src.db.database_router.get_smart_db_session",
                _broken_smart_session,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await logs_writer_loop(shutdown)

        # The loop should have survived the session error
        mock_queue.task_done.assert_called()

    @pytest.mark.asyncio
    async def test_cancelled_error_is_caught(self):
        """CancelledError raised inside the loop hits the except handler (line 311)."""
        shutdown = asyncio.Event()

        mock_queue = MagicMock()
        mock_queue.qsize.return_value = 0
        mock_queue.get_nowait.side_effect = Empty()

        call_count = 0

        async def _sleep_then_cancel(t):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                raise asyncio.CancelledError()

        with (
            patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=mock_queue,
            ),
            patch(SLEEP_PATCH, new_callable=AsyncMock) as mock_sleep,
        ):
            mock_sleep.side_effect = _sleep_then_cancel
            # CancelledError is caught internally; the function should return normally
            await logs_writer_loop(shutdown)

    @pytest.mark.asyncio
    async def test_stop_logs_writer_queue_full(self):
        """When put_nowait raises Full, the warning is logged (line 362)."""
        import src.services.execution.logs.writer as mod

        # Create a non-done task
        never_done = asyncio.Future()

        async def _block():
            await never_done

        task = asyncio.create_task(_block())
        mod._logs_writer_task = task

        full_queue = MagicMock()
        full_queue.put_nowait.side_effect = Full("full")

        try:
            with patch(
                "src.services.execution.logs.writer.get_job_output_queue",
                return_value=full_queue,
            ):
                result = await stop_with(0.05)

            assert result is True
            full_queue.put_nowait.assert_called_once_with(None)
        finally:
            mod._logs_writer_task = None
            never_done.cancel()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
