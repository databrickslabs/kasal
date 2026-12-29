"""Running a crew in the child process and from the parent: config handling, outcomes, queue results and group context."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestRunCrewInProcess:
    """Test run_crew_in_process function."""

    def test_run_crew_in_process_with_none_config(self):
        """Test run_crew_in_process returns error for None config."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        result = run_crew_in_process(
            execution_id="test-123",
            crew_config=None,
            inputs=None,
            group_context=None,
            log_queue=None,
        )

        assert result["status"] == "FAILED"
        assert "crew_config is None" in result["error"]
        assert result["execution_id"] == "test-123"

    def test_run_crew_in_process_with_invalid_config_type(self):
        """Test run_crew_in_process returns error for invalid config type."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        result = run_crew_in_process(
            execution_id="test-456",
            crew_config="not a dict",
            inputs=None,
            group_context=None,
            log_queue=None,
        )

        # String that's not JSON should fail
        assert result["status"] == "FAILED"
        assert "execution_id" in result

    def test_run_crew_in_process_sets_execution_id_env(self):
        """Test that execution ID is set in environment."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        # This will fail early but should set the env var
        with patch.dict(os.environ, {}, clear=False):
            result = run_crew_in_process(
                execution_id="env-test-789",
                crew_config=None,
                inputs=None,
                group_context=None,
                log_queue=None,
            )

            # The function should have set KASAL_EXECUTION_ID
            # (though it may be cleared after)
            assert result["execution_id"] == "env-test-789"

    def test_run_crew_in_process_with_json_string_config(self):
        """Test run_crew_in_process parses JSON string config."""
        import json

        from src.services.agent_builder.process_executor import run_crew_in_process

        # Valid JSON that will still fail later but tests JSON parsing
        config_json = json.dumps({"agents": [], "tasks": []})

        # This will fail later but JSON parsing should work
        result = run_crew_in_process(
            execution_id="json-test",
            crew_config=config_json,
            inputs=None,
            group_context=None,
            log_queue=None,
        )

        # Should fail for other reasons, not JSON parsing
        assert result["execution_id"] == "json-test"


class TestRunCrewIsolated:
    """Test ProcessCrewExecutor.run_crew_isolated method."""

    @pytest.fixture
    def executor(self):
        """Create a ProcessCrewExecutor instance."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_context = MagicMock()
            mock_ctx.return_value = mock_context

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            return ProcessCrewExecutor()

    @pytest.mark.asyncio
    async def test_run_crew_isolated_updates_metrics(self, executor):
        """Test that run_crew_isolated updates execution metrics."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 0
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        mock_group_context = MagicMock()
        mock_group_context.primary_group_id = "group-123"
        mock_group_context.access_token = "test-token"

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            await executor.run_crew_isolated(
                execution_id="test-exec-1",
                crew_config=crew_config,
                group_context=mock_group_context,
            )

        assert executor._metrics["total_executions"] >= 1

    @pytest.mark.asyncio
    async def test_run_crew_isolated_adds_group_context_to_config(self, executor):
        """Test that group context is added to crew config."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 0
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        mock_group_context = MagicMock()
        mock_group_context.primary_group_id = "group-456"
        mock_group_context.access_token = "user-token"

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            await executor.run_crew_isolated(
                execution_id="test-exec-2",
                crew_config=crew_config,
                group_context=mock_group_context,
            )

        # Check that group_id and user_token were added
        assert crew_config.get("group_id") == "group-456"
        assert crew_config.get("user_token") == "user-token"

    @pytest.mark.asyncio
    async def test_run_crew_isolated_handles_terminated_process(self, executor):
        """Test handling of terminated (stopped) processes."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = -15  # SIGTERM
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        mock_group_context = MagicMock()
        mock_group_context.primary_group_id = "group-789"

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            result = await executor.run_crew_isolated(
                execution_id="test-exec-3",
                crew_config=crew_config,
                group_context=mock_group_context,
            )

        assert result["status"] == "STOPPED"
        assert result["exit_code"] == -15

    @pytest.mark.asyncio
    async def test_run_crew_isolated_handles_killed_process(self, executor):
        """Test handling of killed processes (SIGKILL)."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = -9  # SIGKILL
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            result = await executor.run_crew_isolated(
                execution_id="test-exec-4", crew_config=crew_config, group_context=None
            )

        assert result["status"] == "STOPPED"
        assert result["exit_code"] == -9

    @pytest.mark.asyncio
    async def test_run_crew_isolated_handles_failed_process(self, executor):
        """Test handling of failed processes (non-zero exit code)."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 1  # Error exit
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        # The drain thread does result_queue.get(timeout=...); raising → no result,
        # so run_crew_isolated falls back to FAILED based on the non-zero exit code.
        mock_queue.get.side_effect = Exception("queue empty")

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            result = await executor.run_crew_isolated(
                execution_id="test-exec-5", crew_config=crew_config, group_context=None
            )

        assert result["status"] == "FAILED"
        assert result["exit_code"] == 1

    @pytest.mark.asyncio
    async def test_run_crew_isolated_gets_result_from_queue(self, executor):
        """Test that results are retrieved from the queue."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 0
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        # The drain thread reads the result via result_queue.get(timeout=...).
        mock_queue.get.return_value = {
            "status": "COMPLETED",
            "execution_id": "test-exec-6",
            "result": "Test result",
        }

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            result = await executor.run_crew_isolated(
                execution_id="test-exec-6", crew_config=crew_config, group_context=None
            )

        assert result["status"] == "COMPLETED"
        assert result["result"] == "Test result"

    # NOTE: test_run_crew_isolated_sets_debug_tracing_env was removed because
    # debug_tracing_enabled parameter was removed from run_crew_isolated()

    @pytest.mark.asyncio
    async def test_run_crew_isolated_tracks_process(self, executor):
        """Test that process is tracked in running_processes."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 0
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            # The process should be tracked during execution
            await executor.run_crew_isolated(
                execution_id="test-exec-8", crew_config=crew_config, group_context=None
            )

        # Process was added to tracking
        mock_process.start.assert_called_once()


class TestRunCrewWrapper:
    """Test the subprocess wrapper function."""

    def test_run_crew_wrapper_puts_result_in_queue(self):
        """Test that wrapper puts result in queue."""
        from src.services.agent_builder.process_executor import ProcessCrewExecutor

        result_queue = MagicMock()
        log_queue = MagicMock()

        # This will fail with None config but should put error in queue
        ProcessCrewExecutor._run_crew_wrapper(
            execution_id="wrapper-test",
            crew_config=None,
            inputs=None,
            group_context=None,
            result_queue=result_queue,
            log_queue=log_queue,
        )

        # Result should be put in queue
        result_queue.put.assert_called_once()

        # Check the result
        call_args = result_queue.put.call_args[0][0]
        assert call_args["status"] == "FAILED"
        assert call_args["execution_id"] == "wrapper-test"


class TestGroupContextHandling:
    """Test multi-tenant group context handling."""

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
    async def test_group_context_without_access_token(self, executor):
        """Test handling group context without access token."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 0
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        # Group context without access token
        mock_group_context = MagicMock()
        mock_group_context.primary_group_id = "group-no-token"
        mock_group_context.access_token = None

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            await executor.run_crew_isolated(
                execution_id="test-no-token",
                crew_config=crew_config,
                group_context=mock_group_context,
            )

        # group_id should be added, user_token should not
        assert crew_config.get("group_id") == "group-no-token"
        assert crew_config.get("user_token") is None

    @pytest.mark.asyncio
    async def test_no_group_context_logs_warning(self, executor):
        """Test that missing group context logs security warning."""
        mock_process = MagicMock()
        mock_process.pid = 12345
        mock_process.exitcode = 0
        mock_process.start = MagicMock()
        mock_process.join = MagicMock()
        mock_process.is_alive.return_value = False  # already exited

        mock_queue = MagicMock()
        mock_queue.empty.return_value = True

        executor._ctx.Process.return_value = mock_process
        executor._ctx.Queue.return_value = mock_queue

        crew_config = {"agents": [], "tasks": []}

        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            with patch(
                "src.services.agent_builder.process_executor.logger"
            ) as mock_logger:
                await executor.run_crew_isolated(
                    execution_id="test-no-context",
                    crew_config=crew_config,
                    group_context=None,
                )

                # Should log error about missing group context
                mock_logger.error.assert_called()
