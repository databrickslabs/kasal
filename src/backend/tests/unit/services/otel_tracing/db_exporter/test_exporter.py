"""KasalDBSpanExporter: construction, export and span-to-record conversion."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, PropertyMock, patch

from opentelemetry.sdk.trace.export import SpanExportResult

from src.services.otel_tracing.db_exporter import KasalDBSpanExporter

from .support import make_readable_span


class TestKasalDBSpanExporterInit:
    """Tests for KasalDBSpanExporter constructor.

    The exporter uses routed_scoped_session() + create_and_run_loop() in
    _write_batch, so __init__ just sets up the thread pool and state.
    """

    @patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor")
    def test_init_basic(self, mock_executor_cls):
        exporter = KasalDBSpanExporter(job_id="job-1", max_workers=3)

        assert exporter._job_id == "job-1"
        assert exporter._group_context is None
        assert exporter._total_exported == 0
        mock_executor_cls.assert_called_once_with(max_workers=3)

    @patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor")
    def test_init_with_group_context(self, mock_executor_cls):
        exporter = KasalDBSpanExporter(
            job_id="job-2",
            group_context=SimpleNamespace(primary_group_id="g1"),
        )

        assert exporter._job_id == "job-2"
        assert exporter._group_context is not None

    @patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor")
    @patch("sqlalchemy.orm.sessionmaker", create=True)
    @patch("sqlalchemy.create_engine", create=True)
    @patch("src.config.settings.settings")
    def test_init_default_max_workers(
        self,
        mock_settings,
        mock_create_engine,
        mock_session_factory,
        mock_executor_cls,
    ):
        mock_settings.DATABASE_URI = "sqlite+aiosqlite:///:memory:"
        KasalDBSpanExporter(job_id="job-3")
        # Default is 1: serialized writes are required for the single-connection
        # SQLite StaticPool (concurrent writers drop commits across event loops).
        mock_executor_cls.assert_called_once_with(max_workers=1)


class TestKasalDBSpanExporterExport:
    """Tests for the export() method."""

    def _make_exporter(self):
        """Create an exporter with all init dependencies mocked out."""
        with (
            patch(
                "src.services.otel_tracing.db_exporter.ThreadPoolExecutor"
            ) as mock_exec_cls,
            patch("sqlalchemy.orm.sessionmaker", create=True),
            patch("sqlalchemy.create_engine", create=True),
            patch("src.config.settings.settings") as mock_settings,
        ):
            mock_settings.DATABASE_URI = "sqlite+aiosqlite:///:memory:"
            mock_executor = MagicMock()
            mock_exec_cls.return_value = mock_executor
            exporter = KasalDBSpanExporter(job_id="test-job")
        exporter._executor = MagicMock()
        return exporter

    def test_successful_export_single_span(self):
        exporter = self._make_exporter()
        span = make_readable_span(
            name="kasal.crew.kickoff",
            attributes={},
        )
        result = exporter.export([span])

        assert result == SpanExportResult.SUCCESS
        assert exporter._total_exported == 1
        exporter._executor.submit.assert_called_once()

    def test_successful_export_multiple_spans(self):
        exporter = self._make_exporter()
        spans = [
            make_readable_span(name="kasal.crew.kickoff", attributes={}),
            make_readable_span(name="kasal.task.execute", attributes={}),
            make_readable_span(name="kasal.llm.call", attributes={}),
        ]
        result = exporter.export(spans)

        assert result == SpanExportResult.SUCCESS
        assert exporter._total_exported == 3
        exporter._executor.submit.assert_called_once()

    def test_span_to_record_exception_is_caught(self):
        exporter = self._make_exporter()
        bad_span = MagicMock()
        bad_span.name = "bad_span"
        # Make attributes access raise an exception when iterating
        type(bad_span).attributes = PropertyMock(side_effect=RuntimeError("boom"))

        result = exporter.export([bad_span])

        assert result == SpanExportResult.SUCCESS
        # No records produced, so warning emitted and no submit call
        exporter._executor.submit.assert_not_called()

    def test_empty_records_warning(self):
        exporter = self._make_exporter()
        # Patch _span_to_record to return None
        exporter._span_to_record = MagicMock(return_value=None)
        span = make_readable_span()

        with patch("src.services.otel_tracing.db_exporter.logger"):
            result = exporter.export([span])

        assert result == SpanExportResult.SUCCESS
        exporter._executor.submit.assert_not_called()

    def test_export_increments_total_exported(self):
        exporter = self._make_exporter()
        span1 = make_readable_span(name="kasal.llm.call", attributes={})
        span2 = make_readable_span(name="kasal.llm.complete", attributes={})

        exporter.export([span1])
        assert exporter._total_exported == 1

        exporter.export([span2])
        assert exporter._total_exported == 2

    def test_export_empty_span_list(self):
        exporter = self._make_exporter()
        result = exporter.export([])
        assert result == SpanExportResult.SUCCESS
        exporter._executor.submit.assert_not_called()


class TestSpanToRecord:
    """Tests for the _span_to_record method."""

    def _make_exporter(self, group_context=None):
        with (
            patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor"),
            patch("sqlalchemy.orm.sessionmaker", create=True),
            patch("sqlalchemy.create_engine", create=True),
            patch("src.config.settings.settings") as mock_settings,
        ):
            mock_settings.DATABASE_URI = "sqlite+aiosqlite:///:memory:"
            exporter = KasalDBSpanExporter(
                job_id="job-abc",
                group_context=group_context,
            )
        return exporter

    def test_all_fields_populated(self):
        exporter = self._make_exporter()
        span = make_readable_span(
            name="kasal.task.execute",
            attributes={
                "crewai.agent.role": "Researcher",
                "crewai.task.description": "Do research",
            },
            span_id=0xABCD,
            trace_id=0x1234,
            parent_span_id=0x5678,
            status_code_name="OK",
            start_time=1_000_000_000,
            end_time=3_000_000_000,
        )

        record = exporter._span_to_record(span)

        assert record["job_id"] == "job-abc"
        assert record["event_type"] == "task_started"
        assert record["event_source"] == "Researcher"
        assert record["event_context"] == "Do research"
        assert record["span_id"] == "000000000000abcd"
        assert record["trace_id"] == "0000000000001234"
        assert record["parent_span_id"] == "0000000000005678"
        assert record["span_name"] == "kasal.task.execute"
        assert record["status_code"] == "OK"
        assert record["duration_ms"] == 2000
        assert "output" in record
        assert "trace_metadata" in record

    def test_no_parent_span(self):
        exporter = self._make_exporter()
        span = make_readable_span(parent_span_id=None)
        record = exporter._span_to_record(span)
        assert record["parent_span_id"] is None

    def test_with_parent_span(self):
        exporter = self._make_exporter()
        span = make_readable_span(parent_span_id=99)
        record = exporter._span_to_record(span)
        assert record["parent_span_id"] == "0000000000000063"

    def test_no_status(self):
        exporter = self._make_exporter()
        span = make_readable_span(has_status=False)
        record = exporter._span_to_record(span)
        assert record["status_code"] == "UNSET"

    def test_no_start_end_time(self):
        exporter = self._make_exporter()
        span = make_readable_span(start_time=None, end_time=None)
        record = exporter._span_to_record(span)
        assert record["duration_ms"] is None

    def test_created_at_is_the_span_start_not_the_write_time(self):
        """Spans export when they END, so ordering by insert time reordered the
        timeline. The row carries the span's own start instead."""
        exporter = self._make_exporter()
        span = make_readable_span(
            start_time=1_700_000_000_000_000_000,
            end_time=1_700_000_002_000_000_000,
        )

        record = exporter._span_to_record(span)

        assert record["created_at"] == datetime(2023, 11, 14, 22, 13, 20)
        assert record["created_at"].tzinfo is None  # column is naive UTC

    def test_created_at_omitted_when_the_span_has_no_start_time(self):
        """Nothing to record → the column default still applies."""
        exporter = self._make_exporter()
        span = make_readable_span(start_time=None, end_time=None)
        assert exporter._span_to_record(span)["created_at"] is None

    def test_no_start_time_only(self):
        exporter = self._make_exporter()
        span = make_readable_span(start_time=None, end_time=5_000_000_000)
        record = exporter._span_to_record(span)
        assert record["duration_ms"] is None

    def test_with_group_context(self):
        group_ctx = SimpleNamespace(
            primary_group_id="grp-42",
            group_email="test@example.com",
        )
        exporter = self._make_exporter(group_context=group_ctx)
        span = make_readable_span()
        record = exporter._span_to_record(span)

        assert record["group_id"] == "grp-42"
        assert record["group_email"] == "test@example.com"

    def test_without_group_context(self):
        exporter = self._make_exporter(group_context=None)
        span = make_readable_span()
        record = exporter._span_to_record(span)
        assert "group_id" not in record
        assert "group_email" not in record

    def test_group_context_missing_attributes(self):
        """If group_context lacks the expected attributes, getattr returns None."""
        group_ctx = SimpleNamespace()
        exporter = self._make_exporter(group_context=group_ctx)
        span = make_readable_span()
        record = exporter._span_to_record(span)
        assert record["group_id"] is None
        assert record["group_email"] is None


class TestExportIntegration:
    """Integration tests exercising the full export pipeline."""

    def _make_exporter(self, group_context=None):
        with (
            patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor"),
            patch("sqlalchemy.ext.asyncio.async_sessionmaker", create=True),
            patch("sqlalchemy.ext.asyncio.create_async_engine", create=True),
            patch("src.config.settings.settings") as mock_settings,
        ):
            mock_settings.DATABASE_URI = "sqlite+aiosqlite:///:memory:"
            exporter = KasalDBSpanExporter(
                job_id="integration-job",
                group_context=group_context,
            )
        exporter._executor = MagicMock()
        return exporter

    def test_full_pipeline_crew_kickoff(self):
        exporter = self._make_exporter()
        span = make_readable_span(
            name="kasal.crew.kickoff",
            attributes={
                "crewai.agent.role": "Orchestrator",
                "crewai.task.description": "Manage the crew",
                "crew_key": "ck-1",
            },
            span_id=0xFF,
            trace_id=0xAA,
            start_time=1_000_000_000,
            end_time=5_000_000_000,
        )

        result = exporter.export([span])

        assert result == SpanExportResult.SUCCESS
        submit_call = exporter._executor.submit.call_args
        records = submit_call[0][1]
        assert len(records) == 1
        record = records[0]
        assert record["event_type"] == "crew_started"
        assert record["event_source"] == "Orchestrator"
        assert record["event_context"] == "Manage the crew"
        assert record["duration_ms"] == 4000

    def test_full_pipeline_with_group_context(self):
        group_ctx = SimpleNamespace(
            primary_group_id="grp-int",
            group_email="integration@test.com",
        )
        exporter = self._make_exporter(group_context=group_ctx)
        span = make_readable_span(
            name="kasal.llm.call_started",
            attributes={"kasal.agent_name": "LLMAgent"},
        )

        exporter.export([span])

        submit_call = exporter._executor.submit.call_args
        records = submit_call[0][1]
        record = records[0]
        assert record["group_id"] == "grp-int"
        assert record["group_email"] == "integration@test.com"

    def test_full_pipeline_tool_span(self):
        exporter = self._make_exporter()
        span = make_readable_span(
            name="kasal.tool.execute",
            attributes={
                "tool.name": "WebSearch",
                "tool.description": "Searches the web",
                "tool.parameters": '{"query": "AI trends"}',
            },
        )

        exporter.export([span])

        submit_call = exporter._executor.submit.call_args
        records = submit_call[0][1]
        record = records[0]
        assert record["event_type"] == "tool_usage"
        assert record["event_context"] == "tool:WebSearch"
        assert record["output"]["tool_name"] == "WebSearch"
        assert record["trace_metadata"]["tool_parameters"] == {"query": "AI trends"}
