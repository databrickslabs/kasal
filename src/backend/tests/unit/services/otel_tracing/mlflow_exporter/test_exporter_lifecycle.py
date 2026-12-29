"""KasalMLflowSpanExporter construction, export, flush and shutdown."""

from unittest.mock import MagicMock, patch

from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExportResult

from .support import make_exporter, make_span


class TestKasalMLflowSpanExporterInit:
    def test_initialization(self):
        exporter = make_exporter("test-job")
        assert exporter._job_id == "test-job"
        assert exporter._buffer == []
        assert exporter._flushed is False
        assert exporter._is_flow is False

    def test_no_thread_pool(self):
        # Flush is synchronous now — no background ThreadPoolExecutor that the
        # subprocess could kill mid-upload.
        exporter = make_exporter()
        assert not hasattr(exporter, "_executor")


class TestExport:
    def test_returns_success(self):
        exporter = make_exporter()
        spans = [make_span("s1", "crew_started")]
        result = exporter.export(spans)
        assert result == SpanExportResult.SUCCESS

    def test_skips_spans_without_event_type(self):
        exporter = make_exporter()
        span = MagicMock(spec=ReadableSpan)
        span.attributes = {"other.attr": "value"}
        exporter.export([span])
        assert len(exporter._buffer) == 0

    def test_buffers_spans_with_event_type(self):
        exporter = make_exporter()
        spans = [make_span("s1", "crew_started"), make_span("s2", "task_started")]
        exporter.export(spans)
        assert len(exporter._buffer) == 2

    def test_detects_flow_context_from_flow_started(self):
        exporter = make_exporter()
        spans = [make_span("s1", "flow_started")]
        exporter.export(spans)
        assert exporter._is_flow is True

    def test_detects_flow_context_from_flow_created(self):
        exporter = make_exporter()
        spans = [make_span("s1", "flow_created")]
        exporter.export(spans)
        assert exporter._is_flow is True

    def test_crew_completed_triggers_flush_for_crew(self):
        # Flush runs SYNCHRONOUSLY (inline) on crew_completed — the trace must be
        # built before export() returns so the subprocess can't tear down first.
        exporter = make_exporter()
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.export([make_span("s1", "crew_completed")])
        mock_flush.assert_called_once()

    def test_flow_completed_triggers_flush_for_flow(self):
        exporter = make_exporter()
        exporter._is_flow = True
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.export([make_span("s1", "flow_completed")])
        mock_flush.assert_called_once()

    def test_crew_completed_not_flush_when_in_flow_mode(self):
        exporter = make_exporter()
        exporter._is_flow = True
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.export([make_span("s1", "crew_completed")])
        mock_flush.assert_not_called()

    def test_no_flush_after_already_flushed(self):
        exporter = make_exporter()
        exporter._flushed = True
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.export([make_span("s1", "crew_completed")])
        mock_flush.assert_not_called()


class TestFlush:
    def test_empty_buffer_no_action(self):
        exporter = make_exporter()
        exporter._flushed = False
        # Patch _build_mlflow_trace to ensure it's not called
        with patch.object(exporter, "_build_mlflow_trace") as mock_build:
            exporter._flush()
        mock_build.assert_not_called()

    def test_marks_flushed_after_flush(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_build_mlflow_trace"):
            exporter._flush()
        assert exporter._flushed is True

    def test_clears_buffer_after_flush(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_build_mlflow_trace"):
            exporter._flush()
        assert exporter._buffer == []

    def test_second_flush_is_noop(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_build_mlflow_trace") as mock_build:
            exporter._flush()
            exporter._flush()  # second call
        mock_build.assert_called_once()  # only once

    def test_handles_build_error_gracefully(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_completed"))
        with patch.object(
            exporter, "_build_mlflow_trace", side_effect=RuntimeError("build error")
        ):
            exporter._flush()  # Should not raise


class TestShutdown:
    def test_flushes_remaining_buffer(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.shutdown()
        mock_flush.assert_called_once()

    def test_no_flush_when_already_flushed(self):
        exporter = make_exporter()
        exporter._flushed = True
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.shutdown()
        mock_flush.assert_not_called()

    def test_no_flush_when_empty_buffer(self):
        exporter = make_exporter()
        with patch.object(exporter, "_flush") as mock_flush:
            exporter.shutdown()
        mock_flush.assert_not_called()


class TestForceFlush:
    def test_flushes_when_buffer_not_empty(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_flush") as mock_flush:
            result = exporter.force_flush()
        mock_flush.assert_called_once()
        assert result is True

    def test_no_flush_when_empty(self):
        exporter = make_exporter()
        with patch.object(exporter, "_flush") as mock_flush:
            result = exporter.force_flush()
        mock_flush.assert_not_called()
        assert result is True

    def test_returns_true_even_on_exception(self):
        exporter = make_exporter()
        exporter._buffer.append(make_span("s1", "crew_started"))
        with patch.object(exporter, "_flush", side_effect=RuntimeError("flush error")):
            result = exporter.force_flush()
        assert result is True
