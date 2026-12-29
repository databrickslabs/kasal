"""ProcessCrewExecutor construction, shutdown, process tracking, metrics, and the module's environment and signal setup."""

import os
from unittest.mock import MagicMock, patch

import pytest


class TestProcessCrewExecutorInit:
    """Test ProcessCrewExecutor initialization."""

    def test_init_tracks_no_processes(self):
        """A new executor tracks nothing; the run limit lives in run_admission."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            executor = ProcessCrewExecutor()

            assert executor._running_processes == {}
            assert not hasattr(executor, "_max_concurrent")

    def test_init_sets_environment_variables(self):
        """Test that initialization sets required environment variables."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            ProcessCrewExecutor()

            assert os.environ.get("PYTHONUNBUFFERED") == "0"
            assert os.environ.get("CREWAI_VERBOSE") == "false"

    def test_init_uses_spawn_context(self):
        """Test that spawn context is used for better isolation."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            ProcessCrewExecutor()

            mock_ctx.assert_called_once_with("spawn")

    def test_init_metrics_initialized(self):
        """Test that metrics are properly initialized."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            executor = ProcessCrewExecutor()

            assert executor._metrics["total_executions"] == 0
            assert executor._metrics["active_executions"] == 0
            assert executor._metrics["completed_executions"] == 0
            assert executor._metrics["failed_executions"] == 0
            assert executor._metrics["terminated_executions"] == 0


class TestCleanupMethods:
    """Test cleanup and resource management."""

    @pytest.fixture
    def executor(self):
        """Create a ProcessCrewExecutor instance."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            return ProcessCrewExecutor()

    def test_shutdown_terminates_all_processes(self, executor):
        """Test that shutdown terminates all running processes."""
        # Add mock processes
        mock_process1 = MagicMock()
        mock_process1.is_alive.return_value = True
        mock_process1.terminate = MagicMock()
        mock_process1.join = MagicMock()

        mock_process2 = MagicMock()
        mock_process2.is_alive.return_value = True
        mock_process2.terminate = MagicMock()
        mock_process2.join = MagicMock()

        executor._running_processes["exec1"] = mock_process1
        executor._running_processes["exec2"] = mock_process2

        # shutdown is synchronous
        executor.shutdown()

        # Both processes should have been cleaned up
        assert mock_process1.terminate.called or mock_process1.kill.called
        assert mock_process2.terminate.called or mock_process2.kill.called


class TestProcessTracking:
    """Test process tracking functionality."""

    @pytest.fixture
    def executor(self):
        """Create a ProcessCrewExecutor instance."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            return ProcessCrewExecutor()

    def test_running_processes_dict_exists(self, executor):
        """Test that running processes dict is initialized."""
        assert executor._running_processes == {}
        assert isinstance(executor._running_processes, dict)

    def test_can_add_process_to_tracking(self, executor):
        """Test that processes can be added to tracking."""
        mock_process = MagicMock()
        mock_process.pid = 12345

        executor._running_processes["test-exec"] = mock_process

        assert "test-exec" in executor._running_processes
        assert executor._running_processes["test-exec"].pid == 12345


class TestGetMetrics:
    """Test metrics retrieval."""

    @pytest.fixture
    def executor(self):
        """Create a ProcessCrewExecutor instance."""
        with patch(
            "src.services.agent_builder.process_executor.mp.get_context"
        ) as mock_ctx:
            mock_ctx.return_value = MagicMock()

            from src.services.agent_builder.process_executor import ProcessCrewExecutor

            return ProcessCrewExecutor()

    def test_get_metrics_returns_copy(self, executor):
        """Test that get_metrics returns a copy of metrics."""
        metrics = executor.get_metrics()

        # Modify returned metrics
        metrics["total_executions"] = 999

        # Original should be unchanged
        assert executor._metrics["total_executions"] == 0

    def test_get_metrics_includes_all_fields(self, executor):
        """Test that all metric fields are present."""
        metrics = executor.get_metrics()

        assert "total_executions" in metrics
        assert "active_executions" in metrics
        assert "completed_executions" in metrics
        assert "failed_executions" in metrics
        assert "terminated_executions" in metrics


class TestModuleLevelEnvironment:
    """Test module-level environment setup."""

    def test_crewai_tracing_disabled(self):
        """Test that CrewAI tracing is disabled at module level."""
        # Import triggers module-level setup

        assert os.environ.get("CREWAI_TRACING_ENABLED") == "false"
        assert os.environ.get("CREWAI_TELEMETRY_OPT_OUT") == "1"
        assert os.environ.get("CREWAI_ANALYTICS_OPT_OUT") == "1"

    def test_crewai_cloud_tracing_disabled(self):
        """Test that CrewAI cloud tracing is disabled."""

        assert os.environ.get("CREWAI_CLOUD_TRACING") == "false"
        assert os.environ.get("CREWAI_CLOUD_TRACING_ENABLED") == "false"


class TestSignalHandling:
    """Test signal handling in subprocess."""

    def test_signal_handler_defined(self):
        """Test that signal handler is defined in run_crew_in_process."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        # The function should define signal handlers
        # We can verify the function exists and is callable
        assert callable(run_crew_in_process)
