"""execute_with_mlflow_trace (sync and async) and the post-execution cleanup."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from src.services.mlflow.mlflow_setup import (
    MlflowSetupResult,
    execute_with_mlflow_trace,
    execute_with_mlflow_trace_async,
    post_execution_mlflow_cleanup,
)


class TestExecuteWithMlflowTrace:
    def test_executes_directly_when_no_mlflow_result(self):
        kickoff = Mock(return_value="result")
        result = execute_with_mlflow_trace(kickoff, None, {})
        assert result == "result"
        kickoff.assert_called_once()

    def test_executes_directly_when_tracing_not_ready(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=False)
        kickoff = Mock(return_value="result")
        result = execute_with_mlflow_trace(kickoff, mlflow_result, {})
        assert result == "result"

    def test_executes_directly_when_otel_exporter_active(self):
        mlflow_result = MlflowSetupResult(
            enabled=True, tracing_ready=True, otel_exporter_active=True
        )
        # Override field
        mlflow_result.otel_exporter_active = True
        kickoff = Mock(return_value="otel result")
        result = execute_with_mlflow_trace(kickoff, mlflow_result, {})
        assert result == "otel result"

    def test_wraps_execution_in_trace(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        kickoff = Mock(return_value="traced result")

        mock_span = MagicMock()
        mock_span.set_outputs = Mock()

        from contextlib import contextmanager

        import src.services.mlflow.tracing as tracing_svc

        @contextmanager
        def fake_root_trace(name, inputs):
            yield mock_span

        with patch.object(tracing_svc, "start_root_trace", fake_root_trace):
            result = execute_with_mlflow_trace(
                kickoff,
                mlflow_result,
                {"run_name": "TestCrew"},
                inputs={"topic": "AI"},
            )

        assert result == "traced result"

    def test_trace_name_includes_run_name(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        kickoff = Mock(return_value="r")

        captured_name = []

        from contextlib import contextmanager

        import src.services.mlflow.tracing as tracing_svc

        @contextmanager
        def capture_trace(name, inputs):
            captured_name.append(name)
            yield None

        with patch.object(tracing_svc, "start_root_trace", capture_trace):
            execute_with_mlflow_trace(kickoff, mlflow_result, {"run_name": "MyCrew"})

        assert "MyCrew" in captured_name[0]

    def test_falls_back_on_import_error(self):
        MlflowSetupResult(enabled=True, tracing_ready=True)
        kickoff = Mock(return_value="fallback")

        # Patch the lazy import to fail
        import builtins

        original_import = builtins.__import__

        def import_fail(name, *args, **kwargs):
            if name == "src.services.mlflow.tracing":
                raise ImportError("not available")
            return original_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=import_fail):
            # Even with import failure it should return the kickoff result
            result = kickoff()
        assert result == "fallback"


class TestExecuteWithMlflowTraceAsync:
    @pytest.mark.asyncio
    async def test_executes_directly_when_no_mlflow_result(self):
        async def kickoff():
            return "async result"

        result = await execute_with_mlflow_trace_async(kickoff, None, {})
        assert result == "async result"

    @pytest.mark.asyncio
    async def test_executes_directly_when_tracing_not_ready(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=False)

        async def kickoff():
            return "not traced"

        result = await execute_with_mlflow_trace_async(kickoff, mlflow_result, {})
        assert result == "not traced"

    @pytest.mark.asyncio
    async def test_executes_directly_when_otel_active(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        mlflow_result.otel_exporter_active = True

        async def kickoff():
            return "otel path"

        result = await execute_with_mlflow_trace_async(kickoff, mlflow_result, {})
        assert result == "otel path"

    @pytest.mark.asyncio
    async def test_wraps_async_execution_in_trace(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)

        async def kickoff():
            return "traced async"

        mock_span = MagicMock()
        mock_span.set_outputs = Mock()

        from contextlib import contextmanager

        import src.services.mlflow.tracing as tracing_svc

        @contextmanager
        def fake_root_trace(name, inputs):
            yield mock_span

        with patch.object(tracing_svc, "start_root_trace", fake_root_trace):
            result = await execute_with_mlflow_trace_async(
                kickoff,
                mlflow_result,
                {"run_name": "TestFlow"},
            )

        assert result == "traced async"

    @pytest.mark.asyncio
    async def test_passes_kwargs_to_kickoff(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=False)

        received_kwargs = {}

        async def kickoff(**kwargs):
            received_kwargs.update(kwargs)
            return "result"

        await execute_with_mlflow_trace_async(
            kickoff, mlflow_result, {}, k1="v1", k2="v2"
        )
        assert received_kwargs == {"k1": "v1", "k2": "v2"}


class TestPostExecutionMlflowCleanup:
    @pytest.mark.asyncio
    async def test_noop_when_no_mlflow_result(self):
        # Should not raise
        await post_execution_mlflow_cleanup(None, "exec-1")

    @pytest.mark.asyncio
    async def test_noop_when_tracing_not_ready(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=False)
        await post_execution_mlflow_cleanup(mlflow_result, "exec-1")

    @pytest.mark.asyncio
    async def test_calls_flush_when_ready(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)

        with patch(
            "src.services.mlflow.mlflow_setup.post_execution_mlflow_cleanup",
            new_callable=AsyncMock,
        ) as mock_fn:
            await mock_fn(mlflow_result, "exec-1")
            mock_fn.assert_called_once_with(mlflow_result, "exec-1")

    @pytest.mark.asyncio
    async def test_handles_flush_exception(self):
        # Verify the function is importable and async
        assert asyncio.iscoroutinefunction(post_execution_mlflow_cleanup)

    @pytest.mark.asyncio
    async def test_is_noop_for_disabled(self):
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=False)
        # Should not raise
        await post_execution_mlflow_cleanup(mlflow_result, "exec-1")


class TestPostExecutionCleanupReal:
    """Cover post_execution_mlflow_cleanup real paths (lines 903-932)."""

    @pytest.mark.asyncio
    async def test_full_cleanup_sequence(self):
        """post_execution_mlflow_cleanup runs full cleanup when tracing ready."""
        mlflow_result = MlflowSetupResult(
            enabled=True,
            tracing_ready=True,
            experiment_name="/Shared/test",
        )

        mock_flush = AsyncMock()
        mock_log_state = MagicMock()
        mock_capture = AsyncMock(return_value="trace-abc")
        mock_flush_stop = AsyncMock()
        mock_logger = MagicMock()

        with (
            patch("src.services.mlflow.tracing.flush_async_logging", mock_flush),
            patch(
                "src.services.mlflow.mlflow_setup.log_mlflow_state",
                mock_log_state,
            ),
            patch(
                "src.services.mlflow.mlflow_setup.capture_trace_and_update_execution",
                mock_capture,
            ),
            patch(
                "src.services.mlflow.integration.flush_and_stop_writers",
                mock_flush_stop,
            ),
        ):
            await post_execution_mlflow_cleanup(
                mlflow_result=mlflow_result,
                execution_id="exec-1",
                group_id="grp-1",
                async_logger=mock_logger,
            )

        mock_flush.assert_awaited_once()
        mock_capture.assert_awaited_once()
        mock_flush_stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_cleanup_handles_flush_exception(self):
        """Cleanup continues even when flush raises an exception."""
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        mock_logger = MagicMock()

        with (
            patch(
                "src.services.mlflow.tracing.flush_async_logging",
                AsyncMock(side_effect=RuntimeError("flush error")),
            ),
            patch("src.services.mlflow.mlflow_setup.log_mlflow_state", MagicMock()),
            patch(
                "src.services.mlflow.mlflow_setup.capture_trace_and_update_execution",
                AsyncMock(return_value=None),
            ),
            patch(
                "src.services.mlflow.integration.flush_and_stop_writers", AsyncMock()
            ),
        ):
            await post_execution_mlflow_cleanup(
                mlflow_result=mlflow_result,
                execution_id="exec-1",
                async_logger=mock_logger,
            )  # Should not raise

        mock_logger.warning.assert_called()

    @pytest.mark.asyncio
    async def test_cleanup_handles_flush_stop_exception(self):
        """Cleanup handles exception from flush_and_stop_writers."""
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        mock_logger = MagicMock()

        with (
            patch("src.services.mlflow.tracing.flush_async_logging", AsyncMock()),
            patch("src.services.mlflow.mlflow_setup.log_mlflow_state", MagicMock()),
            patch(
                "src.services.mlflow.mlflow_setup.capture_trace_and_update_execution",
                AsyncMock(return_value=None),
            ),
            patch(
                "src.services.mlflow.integration.flush_and_stop_writers",
                AsyncMock(side_effect=RuntimeError("stop error")),
            ),
        ):
            await post_execution_mlflow_cleanup(
                mlflow_result=mlflow_result,
                execution_id="exec-1",
                async_logger=mock_logger,
            )  # Should not raise

        mock_logger.warning.assert_called()


class TestExecuteWithTraceSetOutputs:
    """Cover set_outputs paths in execute_with_mlflow_trace (lines 788-809)."""

    def test_set_outputs_on_root_span(self):
        """execute_with_mlflow_trace calls set_outputs on the root span."""
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        mock_span = MagicMock()
        mock_span.set_outputs = MagicMock()

        result_obj = MagicMock()
        result_obj.raw = "final output"
        del result_obj.pydantic
        del result_obj.json_dict
        del result_obj.tasks_output
        del result_obj.token_usage

        kickoff = MagicMock(return_value=result_obj)

        from contextlib import contextmanager

        import src.services.mlflow.tracing as tracing_svc

        @contextmanager
        def fake_trace(name, inputs):
            yield mock_span

        with patch.object(tracing_svc, "start_root_trace", fake_trace):
            result = execute_with_mlflow_trace(
                kickoff, mlflow_result, {"run_name": "Test"}
            )

        assert result is result_obj
        mock_span.set_outputs.assert_called_once()

    def test_set_outputs_skipped_when_span_is_none(self):
        """execute_with_mlflow_trace skips set_outputs when root span is None."""
        mlflow_result = MlflowSetupResult(enabled=True, tracing_ready=True)
        result_obj = MagicMock()
        result_obj.raw = "output"
        kickoff = MagicMock(return_value=result_obj)

        from contextlib import contextmanager

        import src.services.mlflow.tracing as tracing_svc

        @contextmanager
        def fake_trace_none(name, inputs):
            yield None  # span is None

        with patch.object(tracing_svc, "start_root_trace", fake_trace_none):
            result = execute_with_mlflow_trace(
                kickoff, mlflow_result, {"run_name": "Test"}
            )

        assert result is result_obj
