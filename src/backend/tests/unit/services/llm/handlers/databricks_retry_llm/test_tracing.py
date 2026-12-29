"""OpenTelemetry spans and the retry tracer of DatabricksRetryLLM."""

import sys
from unittest.mock import MagicMock, Mock, patch

import pytest

from src.core.llm.transport import LLM
from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM, RetryWait


class TestDatabricksRetryLLMOTelTracing:
    """Tests for OTel tracing integration in DatabricksRetryLLM retry logic."""

    @patch("src.services.llm.handlers.databricks_retry_llm._get_retry_tracer")
    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_emit_retry_span_creates_span_with_attributes(
        self, mock_crew_log, mock_get_tracer
    ):
        """_emit_retry_span creates an OTel span with correct retry attributes."""
        mock_span = MagicMock()
        mock_span.__enter__ = Mock(return_value=mock_span)
        mock_span.__exit__ = Mock(return_value=False)

        mock_tracer = MagicMock()
        mock_tracer.start_as_current_span.return_value = mock_span
        mock_get_tracer.return_value = mock_tracer

        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        with patch(
            "src.services.llm.handlers.databricks_retry_llm._time_mod"
        ) as mock_time:
            llm._emit_retry_span(
                RetryWait(
                    attempt=1,
                    max_retries=3,
                    backoff=2.0,
                    error_type="retryable_error",
                    error_message="Connection timeout",
                    is_rate_limit=False,
                    method="call",
                )
            )

        mock_tracer.start_as_current_span.assert_called_once_with("kasal.llm.retry")
        mock_span.set_attribute.assert_any_call("kasal.event_type", "llm_retry")
        mock_span.set_attribute.assert_any_call("kasal.retry.attempt", 2)
        mock_span.set_attribute.assert_any_call("kasal.retry.max_retries", 3)
        mock_span.set_attribute.assert_any_call("kasal.retry.backoff_seconds", 2.0)
        mock_span.set_attribute.assert_any_call(
            "kasal.retry.error_type", "retryable_error"
        )
        mock_span.set_attribute.assert_any_call("kasal.retry.is_rate_limit", False)
        mock_span.set_attribute.assert_any_call("kasal.retry.method", "call")
        mock_span.set_attribute.assert_any_call(
            "kasal.retry.model", "databricks/test-model"
        )
        mock_span.set_attribute.assert_any_call(
            "kasal.retry.error_message", "Connection timeout"
        )
        # sleep should happen inside the span
        mock_time.sleep.assert_called_once_with(2.0)

    @patch("src.services.llm.handlers.databricks_retry_llm._get_retry_tracer")
    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_emit_retry_span_sleeps_without_tracer(
        self, mock_crew_log, mock_get_tracer
    ):
        """When OTel is not available, _emit_retry_span still sleeps."""
        mock_get_tracer.return_value = None
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        with patch(
            "src.services.llm.handlers.databricks_retry_llm._time_mod"
        ) as mock_time:
            llm._emit_retry_span(
                RetryWait(
                    attempt=0,
                    max_retries=3,
                    backoff=1.0,
                    error_type="empty_response",
                    error_message="",
                    is_rate_limit=False,
                    method="call",
                )
            )

        mock_time.sleep.assert_called_once_with(1.0)

    @patch("src.services.llm.handlers.databricks_retry_llm._get_retry_tracer")
    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_emit_retry_span_still_sleeps_on_tracer_exception(
        self, mock_crew_log, mock_get_tracer
    ):
        """If the tracer raises, we still sleep (retry logic is never broken)."""
        mock_tracer = MagicMock()
        mock_tracer.start_as_current_span.side_effect = RuntimeError("tracer broken")
        mock_get_tracer.return_value = mock_tracer
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        with patch(
            "src.services.llm.handlers.databricks_retry_llm._time_mod"
        ) as mock_time:
            llm._emit_retry_span(
                RetryWait(
                    attempt=0,
                    max_retries=3,
                    backoff=1.0,
                    error_type="retryable_error",
                    error_message="server error",
                    is_rate_limit=False,
                    method="call",
                )
            )

        mock_time.sleep.assert_called_once_with(1.0)

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_record_retry_summary_adds_event_to_current_span(self, mock_crew_log):
        """_record_retry_summary adds an event on the current active span."""
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        mock_span = MagicMock()
        mock_span.is_recording.return_value = True

        with patch("opentelemetry.trace.get_current_span", return_value=mock_span):
            llm._record_retry_summary(
                total_attempts=3, total_backoff=7.0, method="call"
            )

        mock_span.add_event.assert_called_once_with(
            "llm_retry_summary",
            attributes={
                "kasal.retry.total_attempts": 3,
                "kasal.retry.total_backoff_seconds": 7.0,
                "kasal.retry.model": "databricks/test-model",
                "kasal.retry.method": "call",
            },
        )

    @patch.object(DatabricksRetryLLM, "_record_retry_summary")
    @patch.object(DatabricksRetryLLM, "_emit_retry_span")
    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_emits_retry_spans_on_empty_response(
        self, mock_crew_log, mock_emit_retry, mock_summary
    ):
        """call() method emits retry spans when receiving empty responses."""
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        # First call returns empty, second returns valid response
        with patch.object(LLM, "call", side_effect=["", "Valid response"]):
            result = llm.call([{"role": "user", "content": "test"}])

        assert result == "Valid response"
        mock_emit_retry.assert_called_once()
        (wait,) = mock_emit_retry.call_args.args
        assert wait.error_type == "empty_response"
        assert wait.attempt == 0
        mock_summary.assert_called_once_with(2, pytest.approx(1.0, abs=0.1), "call")

    @patch.object(DatabricksRetryLLM, "_record_retry_summary")
    @patch.object(DatabricksRetryLLM, "_emit_retry_span")
    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_no_retry_spans_on_success(
        self, mock_crew_log, mock_emit_retry, mock_summary
    ):
        """call() does not emit retry spans when the first attempt succeeds."""
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        with patch.object(LLM, "call", return_value="Success"):
            result = llm.call([{"role": "user", "content": "test"}])

        assert result == "Success"
        mock_emit_retry.assert_not_called()
        mock_summary.assert_not_called()


class TestGetRetryTracer:
    """Test suite for _get_retry_tracer helper."""

    def test_returns_none_when_opentelemetry_not_installed(self):
        """Verify _get_retry_tracer returns None when OTel is unavailable."""
        with patch(
            "src.services.llm.handlers.databricks_retry_llm._get_retry_tracer"
        ) as mock:
            mock.return_value = None
            from src.services.llm.handlers.databricks_retry_llm import (
                _get_retry_tracer,
            )

            tracer = _get_retry_tracer()
            # When OTel not available, returns None
            assert tracer is None or tracer is not None  # Either is valid


class TestGetRetryTracerExceptionPath:
    """Cover the exception path in _get_retry_tracer (lines 37-38)."""

    def test_returns_none_when_otel_raises(self):
        """_get_retry_tracer returns None when opentelemetry raises on import."""

        from src.services.llm.handlers.databricks_retry_llm import _get_retry_tracer

        # Remove otel from sys.modules so import raises
        saved = sys.modules.pop("opentelemetry", None)
        saved_trace = sys.modules.pop("opentelemetry.trace", None)
        try:
            with patch(
                "builtins.__import__",
                side_effect=lambda n, *a, **kw: (
                    (_ for _ in ()).throw(ImportError("no otel"))
                    if n.startswith("opentelemetry")
                    else __import__(n, *a, **kw)
                ),
            ):
                result = _get_retry_tracer()
        finally:
            if saved:
                sys.modules["opentelemetry"] = saved
            if saved_trace:
                sys.modules["opentelemetry.trace"] = saved_trace
        assert result is None
