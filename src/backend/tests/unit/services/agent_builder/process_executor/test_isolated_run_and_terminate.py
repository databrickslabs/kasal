"""ProcessCrewExecutor.run_crew_isolated parameters and metrics, and terminate_execution's paths."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.agent_builder.process_executor import ProcessCrewExecutor


class TestProcessCrewExecutorRunCrewIsolated:
    """Test ProcessCrewExecutor run_crew_isolated method"""

    def setup_method(self):
        """Set up test fixtures"""
        with patch("src.services.agent_builder.process_executor.mp.get_context"):
            with patch("src.services.agent_builder.process_executor.os.environ", {}):
                self.executor = ProcessCrewExecutor()

    def _setup_ctx_mocks(self, exitcode=0, queue_result=None):
        """Configure self.executor._ctx to use controlled mock process + queue.

        Updated for app-modes: run_crew_isolated uses self._ctx.Queue/Process,
        not mp.Queue/Process directly. The background drain thread calls
        result_queue.get(timeout=...) — we configure this to return the
        expected result (or raise queue.Empty for fallback to exitcode logic).
        """
        import queue as _queue

        mock_queue_instance = Mock()
        mock_log_queue_instance = Mock()
        mock_process_instance = Mock()

        mock_process_instance.is_alive.return_value = False
        mock_process_instance.exitcode = exitcode
        mock_process_instance.pid = 12345
        mock_process_instance.start = Mock()
        mock_process_instance.join = Mock()

        if queue_result is not None:
            mock_queue_instance.get = Mock(return_value=queue_result)
            mock_queue_instance.get_nowait = Mock(return_value=queue_result)
            mock_queue_instance.empty = Mock(return_value=False)
        else:
            mock_queue_instance.get = Mock(side_effect=_queue.Empty())
            mock_queue_instance.get_nowait = Mock(side_effect=_queue.Empty())
            mock_queue_instance.empty = Mock(return_value=True)

        mock_log_queue_instance.get = Mock(side_effect=_queue.Empty())
        mock_log_queue_instance.empty = Mock(return_value=True)

        # Queue is called twice: first for result_queue, second for log_queue
        self.executor._ctx.Queue = Mock(
            side_effect=[mock_queue_instance, mock_log_queue_instance]
        )
        self.executor._ctx.Process = Mock(return_value=mock_process_instance)

        return mock_queue_instance, mock_process_instance

    @pytest.mark.asyncio
    async def test_run_crew_isolated_basic_parameters(self):
        """Test run_crew_isolated with basic parameters."""
        execution_id = "test-execution-id"
        crew_config = {"agents": [], "tasks": []}
        group_context = Mock()
        group_context.primary_group_id = "grp-test"
        group_context.access_token = None

        mock_queue_instance, _ = self._setup_ctx_mocks(
            exitcode=0,
            queue_result={
                "success": True,
                "result": "Test result",
                "status": "COMPLETED",
            },
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch.object(self.executor, "_process_log_queue", new_callable=AsyncMock),
        ):
            result = await self.executor.run_crew_isolated(
                execution_id, crew_config, group_context
            )

        assert isinstance(result, dict)
        assert "success" in result or "status" in result or "error" in result

    @pytest.mark.asyncio
    async def test_run_crew_isolated_with_inputs(self):
        """Test run_crew_isolated with inputs parameter."""
        execution_id = "test-execution-id"
        crew_config = {"agents": [], "tasks": []}
        group_context = Mock()
        group_context.primary_group_id = "grp-test"
        group_context.access_token = None
        inputs = {"input1": "value1"}

        self._setup_ctx_mocks(
            exitcode=0,
            queue_result={
                "success": True,
                "result": "Test result",
                "status": "COMPLETED",
            },
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch.object(self.executor, "_process_log_queue", new_callable=AsyncMock),
        ):
            result = await self.executor.run_crew_isolated(
                execution_id, crew_config, group_context, inputs
            )

        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_run_crew_isolated_with_timeout(self):
        """Test run_crew_isolated with timeout parameter."""
        execution_id = "test-execution-id"
        crew_config = {"agents": [], "tasks": []}
        group_context = Mock()
        group_context.primary_group_id = "grp-test"
        group_context.access_token = None
        timeout = 30.0

        self._setup_ctx_mocks(
            exitcode=0,
            queue_result={
                "success": True,
                "result": "Test result",
                "status": "COMPLETED",
            },
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch.object(self.executor, "_process_log_queue", new_callable=AsyncMock),
        ):
            result = await self.executor.run_crew_isolated(
                execution_id, crew_config, group_context, timeout=timeout
            )

        assert isinstance(result, dict)

    # NOTE: test_run_crew_isolated_with_debug_tracing was removed because
    # debug_tracing_enabled parameter was removed from run_crew_isolated()

    @pytest.mark.asyncio
    async def test_run_crew_isolated_updates_metrics(self):
        """Test run_crew_isolated updates executor metrics"""
        execution_id = "test-execution-id"
        crew_config = {"agents": [], "tasks": []}
        group_context = Mock()
        group_context.primary_group_id = "grp-test"

        initial_total = self.executor._metrics.get("total_executions", 0)
        self._setup_ctx_mocks(
            exitcode=0, queue_result={"success": True, "result": "Test result"}
        )

        with patch.object(self.executor, "_process_log_queue", new_callable=AsyncMock):
            await self.executor.run_crew_isolated(
                execution_id, crew_config, group_context
            )

        assert self.executor._metrics["total_executions"] == initial_total + 1


class TestProcessCrewExecutorTerminateExecution:
    """Test ProcessCrewExecutor terminate_execution method"""

    def setup_method(self):
        """Set up test fixtures"""
        with patch("src.services.agent_builder.process_executor.mp.get_context"):
            with patch("src.services.agent_builder.process_executor.os.environ", {}):
                self.executor = ProcessCrewExecutor()

    @pytest.mark.asyncio
    async def test_terminate_execution_not_found(self):
        """Test terminate_execution with non-existent execution_id"""
        execution_id = "non-existent-id"

        result = await self.executor.terminate_execution(execution_id)

        assert result is False

    @pytest.mark.asyncio
    async def test_terminate_execution_process_not_alive(self):
        """Test terminate_execution with process that is not alive"""
        execution_id = "test-execution-id"
        mock_process = Mock()
        mock_process.is_alive.return_value = False

        self.executor._running_processes[execution_id] = mock_process

        result = await self.executor.terminate_execution(execution_id)

        # Based on actual implementation, returns True even if process not alive
        assert result is True

    @pytest.mark.asyncio
    async def test_terminate_execution_graceful_termination(self):
        """Test terminate_execution with graceful termination"""
        execution_id = "test-execution-id"
        mock_process = Mock()
        # Alive first, then terminated (and still gone when re-checked)
        mock_process.is_alive.side_effect = [True, False, False]
        mock_process.pid = 12345

        self.executor._running_processes[execution_id] = mock_process

        result = await self.executor.terminate_execution(execution_id)

        assert result is True
        mock_process.terminate.assert_called_once()
        mock_process.join.assert_called()

    @pytest.mark.asyncio
    async def test_terminate_execution_force_kill(self):
        """Test terminate_execution with force kill when graceful fails"""
        execution_id = "test-execution-id"
        mock_process = Mock()
        # Ignores SIGTERM, dies on SIGKILL
        mock_process.is_alive.side_effect = [True, True, False]
        mock_process.pid = 12345

        self.executor._running_processes[execution_id] = mock_process

        result = await self.executor.terminate_execution(execution_id)

        assert result is True
        mock_process.terminate.assert_called_once()
        mock_process.kill.assert_called_once()
        assert mock_process.join.call_count >= 2  # Called after terminate and kill

    @pytest.mark.asyncio
    async def test_terminate_execution_cleans_up_tracking(self):
        """Test terminate_execution cleans up tracking dictionaries"""
        execution_id = "test-execution-id"
        mock_process = Mock()
        mock_process.is_alive.side_effect = [True, False, False]
        mock_process.pid = 12345

        # Set up tracking
        self.executor._running_processes[execution_id] = mock_process

        result = await self.executor.terminate_execution(execution_id)

        assert result is True
        # Should clean up process tracking (based on actual implementation)
        assert execution_id not in self.executor._running_processes
        # Other tracking dictionaries are cleaned up elsewhere, not in terminate_execution

    @pytest.mark.asyncio
    async def test_terminate_execution_with_exception(self):
        """A stop that raises is reported as not stopped, and tracking is dropped."""
        execution_id = "test-execution-id"
        mock_process = Mock()
        mock_process.is_alive.return_value = True
        mock_process.pid = 12345
        mock_process.terminate.side_effect = OSError("Termination failed")

        self.executor._running_processes[execution_id] = mock_process

        with patch(
            "src.services.agent_builder.process_executor.terminate_owned_processes",
            return_value=0,
        ) as owned:
            result = await self.executor.terminate_execution(execution_id)

        assert result is False
        owned.assert_called_once_with(execution_id)
        assert execution_id not in self.executor._running_processes
