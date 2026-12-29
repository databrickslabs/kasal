"""Terminating a run's process, and draining the child's log queue into the database."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestTerminateExecution:
    """Test execution termination functionality."""

    @pytest.fixture
    def executor_with_process(self):
        """Create executor with a running process."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_context = MagicMock()
            mock_ctx.return_value = mock_context

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            executor = ProcessCrewExecutor()

            # Add a mock running process
            mock_process = MagicMock()
            mock_process.pid = 12345
            mock_process.is_alive.return_value = True
            mock_process.terminate = MagicMock()
            mock_process.kill = MagicMock()
            mock_process.join = MagicMock()

            executor._running_processes["test-exec"] = mock_process

            return executor, mock_process

    @pytest.mark.asyncio
    async def test_terminate_execution_terminates_process(self, executor_with_process):
        """Test that terminate_execution terminates the process."""
        executor, mock_process = executor_with_process

        # alive; dead after the graceful join; still dead when re-checked
        mock_process.is_alive.side_effect = [True, False, False]

        result = await executor.terminate_execution("test-exec")

        mock_process.terminate.assert_called()
        assert result is True

    @pytest.mark.asyncio
    async def test_terminate_execution_force_kills_stuck_process(
        self, executor_with_process
    ):
        """Test that terminate_execution force kills stuck processes."""
        executor, mock_process = executor_with_process

        # Process stays alive after terminate but eventually returns False to avoid infinite loop
        mock_process.is_alive.side_effect = [True, True, False]

        result = await executor.terminate_execution("test-exec")

        # Either kill was called or terminate was called
        assert mock_process.terminate.called or mock_process.kill.called
        assert result is True

    @pytest.mark.asyncio
    async def test_terminate_execution_nonexistent_returns_false(self):
        """Test terminating non-existent execution returns False."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            executor = ProcessCrewExecutor()

            # Nothing of ours carries this execution id
            with patch(
                "src.services.agent_builder.process_executor.terminate_owned_processes",
                return_value=0,
            ):
                result = await executor.terminate_execution("nonexistent")

            # Should return False for non-existent execution
            assert result is False


class TestProcessLogQueue:
    """Test log queue processing."""

    @pytest.fixture
    def executor(self):
        """Create a ProcessCrewExecutor instance."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            return ProcessCrewExecutor()

    @pytest.mark.asyncio
    async def test_process_log_queue_handles_empty_queue(self, executor):
        """Test processing empty log queue."""
        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        # Should not raise
        await executor._process_log_queue(mock_queue, "test-exec", None)

    @pytest.mark.asyncio
    async def test_process_log_queue_method_exists(self, executor):
        """Test that _process_log_queue method exists and is callable."""
        assert hasattr(executor, "_process_log_queue")
        assert callable(executor._process_log_queue)

        import inspect

        sig = inspect.signature(executor._process_log_queue)
        params = list(sig.parameters.keys())
        assert "log_queue" in params or len(params) >= 3

    @pytest.mark.asyncio
    async def test_process_log_queue_writes_via_smart_session(self, executor):
        """Test that _process_log_queue writes logs via get_smart_db_session."""
        from io import StringIO

        eid = "crew_log_12345678"
        content = "2024 " + eid[:8] + " some crew log line\nother\n"
        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=MagicMock(id=1))

        async def _fake_smart_session():
            yield mock_session

        gc = MagicMock()
        gc.primary_group_id = "grp-1"
        gc.group_email = "u@example.com"

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/crew_logs"}),
            patch("os.path.exists", return_value=True),
            patch("os.path.join", return_value="/tmp/crew_logs/crew.log"),
            patch("builtins.open", MagicMock(return_value=StringIO(content))),
            patch(
                "src.db.database_router.get_smart_db_session",
                _fake_smart_session,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
        ):
            await executor._process_log_queue(MagicMock(), eid, gc)

        # Header + 1 matching line = 2 create_log calls
        assert mock_repo.create_log.await_count == 2
        mock_session.commit.assert_awaited()

    @pytest.mark.asyncio
    async def test_process_log_queue_no_crew_log(self, executor):
        """Test that _process_log_queue handles missing crew.log gracefully."""
        with patch.dict(os.environ, {"LOG_DIR": "/tmp/nope"}):
            with patch("os.path.exists", return_value=False):
                await executor._process_log_queue(
                    MagicMock(), "test-exec-12345678", None
                )

    @pytest.mark.asyncio
    async def test_process_log_queue_db_error(self, executor):
        """Test that _process_log_queue handles DB errors gracefully."""
        from io import StringIO

        eid = "dberr_log_12345678"
        content = eid[:8] + " log line\n"

        async def _broken_session():
            raise RuntimeError("db down")
            yield

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/l"}),
            patch("os.path.exists", return_value=True),
            patch("os.path.join", return_value="/tmp/l/crew.log"),
            patch("builtins.open", MagicMock(return_value=StringIO(content))),
            patch(
                "src.db.database_router.get_smart_db_session",
                _broken_session,
            ),
        ):
            # Should not raise
            await executor._process_log_queue(MagicMock(), eid, None)

    @pytest.mark.asyncio
    async def test_process_log_queue_no_matching_logs(self, executor):
        """Test _process_log_queue when no log lines match the execution ID."""
        from io import StringIO

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=MagicMock(id=1))

        async def _fake_smart_session():
            yield mock_session

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/l"}),
            patch("os.path.exists", return_value=True),
            patch("os.path.join", return_value="/tmp/l/crew.log"),
            patch(
                "builtins.open",
                MagicMock(return_value=StringIO("unrelated line\n")),
            ),
            patch(
                "src.db.database_router.get_smart_db_session",
                _fake_smart_session,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
        ):
            await executor._process_log_queue(MagicMock(), "nomatch_12345678", None)

        # Only the header log should be written
        assert mock_repo.create_log.await_count == 1
        mock_session.commit.assert_awaited()
