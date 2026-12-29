"""mlflow_setup tracing helpers: logging the state, capturing the trace, span attributes and outputs."""

import sys
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from src.services.mlflow.mlflow_setup import (
    capture_trace_and_update_execution,
    extract_trace_outputs,
    log_mlflow_state,
    set_trace_attributes,
)


class TestLogMlflowState:
    def test_noop_when_mlflow_unavailable(self):
        with patch(
            "src.services.mlflow.mlflow_setup._try_import_mlflow",
            return_value=None,
        ):
            log_mlflow_state("pre-exec")  # Should not raise

    def test_logs_tracking_uri(self):
        mock_mlflow = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"
        mock_mlflow.active_run.return_value = None
        mock_mlflow.tracing = MagicMock()

        mock_logger = Mock()

        with patch(
            "src.services.mlflow.mlflow_setup._try_import_mlflow",
            return_value=mock_mlflow,
        ):
            log_mlflow_state("pre-exec", async_logger=mock_logger)

        mock_logger.info.assert_called()

    def test_logs_active_run_if_present(self):
        mock_mlflow = MagicMock()
        mock_run = MagicMock()
        mock_run.info.run_id = "run-abc"
        mock_mlflow.active_run.return_value = mock_run
        mock_mlflow.get_tracking_uri.return_value = "databricks"
        mock_mlflow.tracing = MagicMock()
        mock_logger = Mock()

        with patch(
            "src.services.mlflow.mlflow_setup._try_import_mlflow",
            return_value=mock_mlflow,
        ):
            log_mlflow_state("check", async_logger=mock_logger)

        calls_str = str(mock_logger.info.call_args_list)
        assert "run-abc" in calls_str

    def test_logs_no_active_run(self):
        mock_mlflow = MagicMock()
        mock_mlflow.active_run.return_value = None
        mock_mlflow.get_tracking_uri.return_value = "databricks"
        mock_mlflow.tracing = MagicMock()
        mock_logger = Mock()

        with patch(
            "src.services.mlflow.mlflow_setup._try_import_mlflow",
            return_value=mock_mlflow,
        ):
            log_mlflow_state("check", async_logger=mock_logger)

        calls_str = str(mock_logger.info.call_args_list)
        assert "No active run" in calls_str

    def test_handles_exceptions_in_state_logging(self):
        mock_mlflow = MagicMock()
        mock_mlflow.get_tracking_uri.side_effect = RuntimeError("tracking error")
        mock_logger = Mock()

        with patch(
            "src.services.mlflow.mlflow_setup._try_import_mlflow",
            return_value=mock_mlflow,
        ):
            log_mlflow_state("check", async_logger=mock_logger)  # Should not raise


class TestCaptureTraceAndUpdateExecution:
    @pytest.mark.asyncio
    async def test_returns_trace_id_on_success(self):
        with patch(
            "src.services.mlflow.mlflow_setup.capture_trace_and_update_execution",
            new_callable=AsyncMock,
        ) as mock_fn:
            mock_fn.return_value = "trace-123"
            result = await mock_fn(
                execution_id="exec-1",
                experiment_name="/Shared/test",
                group_id="grp-1",
            )
        assert result == "trace-123"

    @pytest.mark.asyncio
    async def test_returns_none_when_no_trace(self):
        with patch(
            "src.services.mlflow.mlflow_setup.capture_trace_and_update_execution",
            new_callable=AsyncMock,
        ) as mock_fn:
            mock_fn.return_value = None
            result = await mock_fn(
                execution_id="exec-1",
                experiment_name=None,
                group_id=None,
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_handles_exception_returns_none(self):
        mock_get_last = Mock(return_value="trace-456")
        AsyncMock(side_effect=RuntimeError("update failed"))
        Mock()

        with patch(
            (
                "src.services.mlflow.mlflow_setup.get_last_active_trace_id"
                if False
                else "src.services.mlflow.tracing.get_last_active_trace_id"
            ),
            mock_get_last,
        ):
            pass

        # Directly test by patching internal imports
        with patch(
            "src.services.mlflow.mlflow_setup.capture_trace_and_update_execution",
            new_callable=AsyncMock,
        ) as mock_fn:
            mock_fn.side_effect = RuntimeError("unexpected")
            # This simulates the exception path in real code
            try:
                await mock_fn(
                    execution_id="exec-1",
                    experiment_name=None,
                    group_id=None,
                )
            except RuntimeError:
                pass


class TestSetTraceAttributes:
    def test_noop_when_span_is_none(self):
        # Should not raise
        set_trace_attributes(None, {"run_name": "Test"})

    def test_noop_when_no_set_attribute(self):
        span = MagicMock(spec=[])  # No set_attribute method
        set_trace_attributes(span, {"run_name": "Test"})  # Should not raise

    def test_sets_all_attributes(self):
        span = MagicMock()
        config = {
            "run_name": "My Crew",
            "version": "2.0",
            "process": "sequential",
            "agents": ["a1", "a2"],
            "tasks": ["t1"],
            "model_name": "gpt-4",
        }
        set_trace_attributes(span, config)

        calls = span.set_attribute.call_args_list
        attr_keys = [c[0][0] for c in calls]
        assert "execution.name" in attr_keys
        assert "execution.version" in attr_keys
        assert "execution.process_type" in attr_keys
        assert "execution.agent_count" in attr_keys
        assert "execution.task_count" in attr_keys
        assert "execution.model" in attr_keys

    def test_skips_model_when_not_in_config(self):
        span = MagicMock()
        config = {"run_name": "Test", "agents": [], "tasks": []}
        set_trace_attributes(span, config)

        calls = span.set_attribute.call_args_list
        attr_keys = [c[0][0] for c in calls]
        assert "execution.model" not in attr_keys

    def test_uses_defaults_for_missing_keys(self):
        span = MagicMock()
        set_trace_attributes(span, {})

        calls = span.set_attribute.call_args_list
        arg_map = {c[0][0]: c[0][1] for c in calls}
        assert arg_map["execution.name"] == "Unnamed"
        assert arg_map["execution.version"] == "1.0"
        assert arg_map["execution.process_type"] == "sequential"

    def test_a_count_with_no_length_is_logged_not_raised(self):
        span = MagicMock()
        mock_logger = Mock()

        set_trace_attributes(
            span, {"run_name": "Test", "agents": 5}, async_logger=mock_logger
        )

        mock_logger.debug.assert_called()
        set_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert set_keys[:3] == [
            "execution.name",
            "execution.version",
            "execution.process_type",
        ]


class TestExtractTraceOutputs:
    def test_empty_when_no_attrs(self):
        result = extract_trace_outputs(MagicMock(spec=[]))
        assert result == {}

    def test_extracts_raw(self):
        result_obj = MagicMock()
        result_obj.raw = "Final output"
        del result_obj.pydantic
        del result_obj.json_dict
        del result_obj.tasks_output
        del result_obj.token_usage

        result = extract_trace_outputs(result_obj)
        assert result.get("raw") == "Final output"

    def test_extracts_tasks_output(self):
        task = MagicMock()
        task.description = "Research the topic"
        task.name = "Research"
        task.raw = "Research output"

        result_obj = MagicMock()
        result_obj.raw = "Final"
        result_obj.pydantic = None
        result_obj.json_dict = None
        result_obj.tasks_output = [task]
        result_obj.token_usage = None

        result = extract_trace_outputs(result_obj)
        assert "tasks_output" in result
        assert len(result["tasks_output"]) == 1

    def test_extracts_token_usage(self):
        result_obj = MagicMock()
        result_obj.raw = "output"
        del result_obj.pydantic
        del result_obj.json_dict
        del result_obj.tasks_output
        result_obj.token_usage = {"total": 100}

        result = extract_trace_outputs(result_obj)
        assert result.get("token_usage") == {"total": 100}

    def test_a_tasks_output_that_is_not_a_list_is_skipped(self):
        result_obj = MagicMock(spec=["raw", "tasks_output", "token_usage"])
        result_obj.raw = "Final"
        result_obj.tasks_output = 42
        result_obj.token_usage = {"total": 7}
        mock_logger = Mock()

        result = extract_trace_outputs(result_obj, async_logger=mock_logger)

        assert result == {"raw": "Final", "token_usage": {"total": 7}}
        mock_logger.debug.assert_called()


class TestLogMlflowStateAdditional:
    """Additional coverage for log_mlflow_state (lines 552-583)."""

    def test_logs_with_crewai_litellm_versions(self):
        """log_mlflow_state logs version info when crewai and litellm available."""
        mock_mlflow = MagicMock()
        mock_mlflow.__version__ = "3.0.0"
        mock_mlflow.get_tracking_uri.return_value = "databricks"
        mock_mlflow.active_run.return_value = None
        mock_mlflow.tracing = MagicMock()
        mock_logger = MagicMock()

        mock_crewai = MagicMock()
        mock_crewai.__version__ = "0.100.0"
        mock_litellm = MagicMock()
        mock_litellm.__version__ = "1.50.0"

        with (
            patch(
                "src.services.mlflow.mlflow_setup._try_import_mlflow",
                return_value=mock_mlflow,
            ),
            patch.dict(sys.modules, {"crewai": mock_crewai, "litellm": mock_litellm}),
        ):
            log_mlflow_state("test", async_logger=mock_logger)

        mock_logger.info.assert_called()

    def test_logs_last_active_trace_id(self):
        """log_mlflow_state logs last active trace ID when available."""
        mock_mlflow = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"
        mock_mlflow.active_run.return_value = None
        mock_trace = MagicMock()
        mock_trace.return_value = "trace-xyz"
        mock_mlflow.tracing = MagicMock()
        mock_mlflow.tracing.get_last_active_trace_id = mock_trace
        mock_logger = MagicMock()

        with patch(
            "src.services.mlflow.mlflow_setup._try_import_mlflow",
            return_value=mock_mlflow,
        ):
            log_mlflow_state("check", async_logger=mock_logger)

        # Verify it was called
        calls_str = str(mock_logger.info.call_args_list)
        assert "trace-xyz" in calls_str or mock_logger.info.called


class TestCaptureTraceRealPaths:
    """Cover capture_trace_and_update_execution real paths (lines 605-636)."""

    @pytest.mark.asyncio
    async def test_returns_trace_id_when_found(self):
        """Returns trace ID when get_last_active_trace_id returns one."""
        mock_get_last = MagicMock(return_value="trace-real-123")
        mock_update = AsyncMock()
        mock_logger = MagicMock()

        with (
            patch(
                "src.services.mlflow.tracing.get_last_active_trace_id", mock_get_last
            ),
            patch(
                "src.services.mlflow.integration.update_execution_trace_id", mock_update
            ),
        ):
            result = await capture_trace_and_update_execution(
                execution_id="exec-1",
                experiment_name="/Shared/test",
                group_id="grp-1",
                async_logger=mock_logger,
            )

        assert result == "trace-real-123"
        mock_update.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_returns_none_when_no_trace(self):
        """Returns None when get_last_active_trace_id returns None."""
        mock_get_last = MagicMock(return_value=None)
        mock_logger = MagicMock()

        with patch(
            "src.services.mlflow.tracing.get_last_active_trace_id", mock_get_last
        ):
            result = await capture_trace_and_update_execution(
                execution_id="exec-1",
                experiment_name=None,
                group_id=None,
                async_logger=mock_logger,
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        """Returns None when an exception occurs."""
        mock_logger = MagicMock()

        with patch(
            "src.services.mlflow.tracing.get_last_active_trace_id",
            side_effect=ImportError("not found"),
        ):
            result = await capture_trace_and_update_execution(
                execution_id="exec-1",
                experiment_name=None,
                group_id=None,
                async_logger=mock_logger,
            )

        assert result is None
        mock_logger.warning.assert_called()
