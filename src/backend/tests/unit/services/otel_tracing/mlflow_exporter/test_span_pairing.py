"""Pairing start/end events into spans and creating the MLflow spans."""

from unittest.mock import MagicMock

from src.services.otel_tracing.mlflow_exporter import _SpanSpec

from .support import make_exporter, make_span


class TestPairEvents:
    def test_pairs_crew_started_crew_completed(self):
        exporter = make_exporter()
        spans = [
            make_span("s1", "crew_started", start_time=1000, end_time=1001),
            make_span("s2", "crew_completed", start_time=5000, end_time=5001),
        ]
        paired, instants = exporter._pair_events(spans)
        assert len(paired) == 1
        assert paired[0].event_type == "crew_started"
        assert paired[0].start_time == 1000
        assert paired[0].end_time == 5001

    def test_unpaired_start_becomes_instant(self):
        exporter = make_exporter()
        spans = [make_span("s1", "crew_started", start_time=1000, end_time=1001)]
        paired, instants = exporter._pair_events(spans)
        assert len(paired) == 0
        assert len(instants) == 1

    def test_standalone_event_becomes_instant(self):
        exporter = make_exporter()
        spans = [make_span("s1", "flow_created", start_time=1000, end_time=1001)]
        paired, instants = exporter._pair_events(spans)
        # flow_created is not in _EVENT_PAIRS (it's not a start event)
        assert len(instants) == 1

    def test_pairs_task_started_task_completed(self):
        exporter = make_exporter()
        spans = [
            make_span(
                "s1", "task_started", task_name="Research", start_time=100, end_time=101
            ),
            make_span(
                "s2",
                "task_completed",
                task_name="Research",
                start_time=500,
                end_time=501,
            ),
        ]
        paired, instants = exporter._pair_events(spans)
        assert len(paired) == 1

    def test_merges_attributes_from_start_and_end(self):
        exporter = make_exporter()
        spans = [
            make_span(
                "s1",
                "crew_started",
                extra_attrs={"kasal.start_info": "begin"},
                start_time=100,
                end_time=101,
            ),
            make_span(
                "s2",
                "crew_completed",
                extra_attrs={"kasal.end_info": "end"},
                start_time=500,
                end_time=501,
            ),
        ]
        paired, _ = exporter._pair_events(spans)
        assert "kasal.start_info" in paired[0].attributes
        assert "kasal.end_info" in paired[0].attributes

    def test_error_status_from_end_span(self):
        exporter = make_exporter()
        spans = [
            make_span("s1", "task_started", start_time=100, end_time=101),
            make_span(
                "s2",
                "task_completed",
                start_time=500,
                end_time=501,
                status_code_name="ERROR",
            ),
        ]
        paired, _ = exporter._pair_events(spans)
        assert paired[0].status == "ERROR"


class TestDetermineHierarchyLevel:
    def test_crew_events(self):
        exporter = make_exporter()
        for event_type in [
            "crew_started",
            "crew_completed",
            "flow_started",
            "flow_completed",
        ]:
            assert exporter._determine_hierarchy_level(event_type) == "crew"

    def test_agent_events(self):
        exporter = make_exporter()
        for event_type in ["agent_execution", "llm_response"]:
            assert exporter._determine_hierarchy_level(event_type) == "agent"

    def test_task_events(self):
        exporter = make_exporter()
        for event_type in ["task_started", "task_completed", "task_failed"]:
            assert exporter._determine_hierarchy_level(event_type) == "task"

    def test_leaf_event(self):
        exporter = make_exporter()
        assert exporter._determine_hierarchy_level("tool_usage") == "leaf"
        assert exporter._determine_hierarchy_level("llm_call") == "leaf"


class TestCreateMlflowSpan:
    def test_returns_span_id_on_success(self):
        exporter = make_exporter()
        mock_client = MagicMock()
        mock_child = MagicMock()
        mock_child.span_id = "span-abc"
        mock_client.start_span.return_value = mock_child

        span_id = exporter._create_mlflow_span(
            client=mock_client,
            trace_id="trace-1",
            parent_id="parent-1",
            spec=_SpanSpec(
                name="test-span",
                start_time=1000,
                end_time=2000,
                outputs={"result": "ok"},
                attributes={"kasal.event": "test"},
            ),
        )
        assert span_id == "span-abc"

    def test_returns_none_on_error(self):
        exporter = make_exporter()
        mock_client = MagicMock()
        mock_client.start_span.side_effect = RuntimeError("mlflow error")

        span_id = exporter._create_mlflow_span(
            client=mock_client,
            trace_id="trace-1",
            parent_id="parent-1",
            spec=_SpanSpec(
                name="test-span",
                start_time=1000,
                end_time=2000,
                outputs={},
                attributes={},
            ),
        )
        assert span_id is None

    def test_sets_outputs_when_provided(self):
        exporter = make_exporter()
        mock_client = MagicMock()
        mock_child = MagicMock()
        mock_child.span_id = "s1"
        mock_client.start_span.return_value = mock_child

        exporter._create_mlflow_span(
            client=mock_client,
            trace_id="t1",
            parent_id="p1",
            spec=_SpanSpec(
                name="span",
                start_time=0,
                end_time=1,
                outputs={"key": "value"},
                attributes={},
            ),
        )

        end_call_kwargs = mock_client.end_span.call_args.kwargs
        assert "outputs" in end_call_kwargs

    def test_skips_empty_outputs(self):
        exporter = make_exporter()
        mock_client = MagicMock()
        mock_child = MagicMock()
        mock_child.span_id = "s1"
        mock_client.start_span.return_value = mock_child

        exporter._create_mlflow_span(
            client=mock_client,
            trace_id="t1",
            parent_id="p1",
            spec=_SpanSpec(
                name="span",
                start_time=0,
                end_time=1,
                outputs={},
                attributes={},
            ),
        )

        end_call_kwargs = mock_client.end_span.call_args.kwargs
        assert "outputs" not in end_call_kwargs
