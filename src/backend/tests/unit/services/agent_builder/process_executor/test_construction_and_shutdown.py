"""ProcessCrewExecutor: construction, metrics copies, context-manager use, attributes, the global instance and shutdown."""

from unittest.mock import Mock, patch

from src.services.agent_builder.process_executor import ProcessCrewExecutor


class TestProcessCrewExecutorInit:
    """Test ProcessCrewExecutor initialization"""

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_process_crew_executor_init_default(self, mock_get_context):
        """Test ProcessCrewExecutor __init__ with default parameters"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        assert executor._ctx == mock_ctx
        assert isinstance(executor._running_processes, dict)
        assert isinstance(executor._metrics, dict)
        mock_get_context.assert_called_once_with("spawn")

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_process_crew_executor_init_creates_empty_tracking(self, mock_get_context):
        """Test ProcessCrewExecutor __init__ creates empty tracking dictionaries"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        assert len(executor._running_processes) == 0

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_process_crew_executor_init_creates_metrics(self, mock_get_context):
        """Test ProcessCrewExecutor __init__ creates metrics dictionary"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        expected_metrics = {
            "total_executions": 0,
            "active_executions": 0,
            "completed_executions": 0,
            "failed_executions": 0,
            "terminated_executions": 0,
        }
        assert executor._metrics == expected_metrics

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch.dict(
        "src.services.agent_builder.process_executor.os.environ", {}, clear=True
    )
    def test_process_crew_executor_init_sets_environment_variables(
        self, mock_get_context
    ):
        """Test ProcessCrewExecutor __init__ sets environment variables"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        with patch(
            "src.services.agent_builder.process_executor.os.environ", {}
        ) as mock_environ:
            ProcessCrewExecutor()

            assert mock_environ["PYTHONUNBUFFERED"] == "0"
            assert mock_environ["CREWAI_VERBOSE"] == "false"


class TestProcessCrewExecutorGetMetrics:
    """Test ProcessCrewExecutor get_metrics method"""

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_get_metrics_returns_copy(self, mock_get_context):
        """Test get_metrics returns a copy of metrics"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        metrics = executor.get_metrics()

        # Should return a copy, not the original
        assert metrics == executor._metrics
        assert metrics is not executor._metrics

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_get_metrics_contains_expected_keys(self, mock_get_context):
        """Test get_metrics contains all expected metric keys"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        metrics = executor.get_metrics()

        expected_keys = {
            "total_executions",
            "active_executions",
            "completed_executions",
            "failed_executions",
            "terminated_executions",
        }
        assert set(metrics.keys()) == expected_keys

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_get_metrics_modification_doesnt_affect_original(self, mock_get_context):
        """Test modifying returned metrics doesn't affect original"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()
        original_total = executor._metrics["total_executions"]

        metrics = executor.get_metrics()
        metrics["total_executions"] = 999

        assert executor._metrics["total_executions"] == original_total


class TestProcessCrewExecutorContextManager:
    """Test ProcessCrewExecutor context manager methods"""

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_context_manager_enter(self, mock_get_context):
        """Test ProcessCrewExecutor __enter__ method"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        result = executor.__enter__()

        assert result is executor

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_context_manager_exit(self, mock_get_context):
        """Test ProcessCrewExecutor __exit__ method"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()
        executor.shutdown = Mock()

        result = executor.__exit__(None, None, None)

        executor.shutdown.assert_called_once_with(wait=True)
        assert result is False

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_context_manager_exit_with_exception(self, mock_get_context):
        """Test ProcessCrewExecutor __exit__ method with exception"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()
        executor.shutdown = Mock()

        result = executor.__exit__(Exception, Exception("test"), None)

        executor.shutdown.assert_called_once_with(wait=True)
        assert result is False

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_context_manager_usage(self, mock_get_context):
        """Test ProcessCrewExecutor can be used as context manager"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        with patch.object(ProcessCrewExecutor, "shutdown") as mock_shutdown:
            with ProcessCrewExecutor() as executor:
                assert isinstance(executor, ProcessCrewExecutor)

            mock_shutdown.assert_called_once_with(wait=True)


class TestProcessCrewExecutorAttributes:
    """Test ProcessCrewExecutor attribute access"""

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_executor_has_required_attributes(self, mock_get_context):
        """Test that executor has all required attributes after initialization"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        # Check all required attributes exist
        assert hasattr(executor, "_ctx")
        assert hasattr(executor, "_running_processes")
        assert hasattr(executor, "_metrics")

        # Check attribute types
        assert executor._ctx == mock_ctx
        assert isinstance(executor._running_processes, dict)
        assert isinstance(executor._metrics, dict)


class TestProcessCrewExecutorConstants:
    """Test ProcessCrewExecutor constants and module-level attributes"""

    def test_global_instance_exists(self):
        """Test that global process_crew_executor instance exists"""
        from src.services.agent_builder.process_executor import process_crew_executor

        assert process_crew_executor is not None
        assert isinstance(process_crew_executor, ProcessCrewExecutor)


class TestProcessCrewExecutorShutdown:
    """Test ProcessCrewExecutor shutdown method (basic tests only)"""

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_shutdown_method_exists(self, mock_get_context):
        """Test shutdown method exists and is callable"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        # Should have shutdown method
        assert hasattr(executor, "shutdown")
        assert callable(executor.shutdown)

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_shutdown_with_no_running_processes(self, mock_get_context):
        """Test shutdown with no running processes"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        # Should not raise an exception
        executor.shutdown(wait=False)
        assert True

    @patch("src.services.agent_builder.process_executor.mp.get_context")
    @patch("src.services.agent_builder.process_executor.os.environ", {})
    def test_shutdown_clears_tracking_dictionaries(self, mock_get_context):
        """Test shutdown clears tracking dictionaries"""
        mock_ctx = Mock()
        mock_get_context.return_value = mock_ctx

        executor = ProcessCrewExecutor()

        # Add some mock data
        executor._running_processes["test"] = Mock()

        executor.shutdown(wait=False)

        # Should clear all tracking
        assert len(executor._running_processes) == 0


class TestProcessCrewExecutorAdvancedStaticMethods:
    """Test ProcessCrewExecutor advanced static methods"""

    def test_run_crew_wrapper_signature(self):
        """Test _run_crew_wrapper static method signature"""
        # Should be callable (even if it fails due to missing dependencies)
        assert hasattr(ProcessCrewExecutor, "_run_crew_wrapper")
        assert callable(ProcessCrewExecutor._run_crew_wrapper)
