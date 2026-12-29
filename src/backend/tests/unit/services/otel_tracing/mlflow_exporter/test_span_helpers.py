"""Pure helpers of the MLflow exporter: span names, pairing keys, extracted fields and span types."""

from unittest.mock import MagicMock, patch

from opentelemetry.sdk.trace import ReadableSpan

from src.services.otel_tracing.mlflow_exporter import (
    _END_TO_STARTS,
    _EVENT_PAIRS,
    _as_chat_outputs,
    _build_pairing_key,
    _build_span_name,
    _extract_agent_name,
    _extract_span_attrs,
    _extract_span_outputs,
    _extract_task_name,
    _PairedSpan,
    _span_type_for,
)

from .support import make_exporter, make_span


class TestBuildSpanName:
    def test_crew_event_no_context(self):
        result = _build_span_name("crew_started", {})
        assert result == "crew_started"

    def test_agent_event_with_agent(self):
        result = _build_span_name("agent_execution", {"kasal.agent_name": "Alice"})
        assert result == "agent:Alice"

    def test_task_event_with_task(self):
        result = _build_span_name("task_started", {"kasal.task_name": "Research Topic"})
        assert result == "task:Research Topic"

    def test_tool_event_with_tool(self):
        result = _build_span_name("tool_usage", {"kasal.tool_name": "WebSearch"})
        assert result == "tool:WebSearch"

    def test_truncates_task_name(self):
        long_task = "A" * 100
        result = _build_span_name("task_started", {"kasal.task_name": long_task})
        assert len(result) <= len("task:") + 80

    def test_fallback_uses_event_type(self):
        result = _build_span_name("memory_write", {})
        assert result == "memory_write"


class TestBuildPairingKey:
    def test_includes_event_type(self):
        key = _build_pairing_key("crew_started", {})
        assert "crew_started" in key

    def test_uses_task_as_suffix(self):
        key = _build_pairing_key("task_started", {"kasal.task_name": "Research"})
        assert "Research" in key

    def test_uses_agent_when_no_task(self):
        key = _build_pairing_key("agent_execution", {"kasal.agent_name": "Bob"})
        assert "Bob" in key

    def test_uses_tool_when_present(self):
        key = _build_pairing_key("tool_usage", {"kasal.tool_name": "Search"})
        assert "Search" in key

    def test_empty_suffix_for_no_context(self):
        key = _build_pairing_key("flow_started", {})
        assert key == "flow_started:"


class TestExtractAgentName:
    def test_from_agent_name_attr(self):
        assert _extract_agent_name({"kasal.agent_name": "Alice"}) == "Alice"

    def test_from_extra_agent_role(self):
        assert (
            _extract_agent_name({"kasal.extra.agent_role": "Researcher"})
            == "Researcher"
        )

    def test_empty_string_when_missing(self):
        assert _extract_agent_name({}) == ""


class TestExtractTaskName:
    def test_from_task_name_attr(self):
        assert (
            _extract_task_name({"kasal.task_name": "Research Topic"})
            == "Research Topic"
        )

    def test_from_extra_task_name(self):
        assert (
            _extract_task_name({"kasal.extra.task_name": "Write Report"})
            == "Write Report"
        )

    def test_empty_string_when_missing(self):
        assert _extract_task_name({}) == ""


class TestExtractSpanOutputs:
    def test_extracts_content(self):
        span = make_span(output_content="Here is the answer")
        result = _extract_span_outputs(span)
        assert "content" in result
        assert result["content"] == "Here is the answer"

    def test_truncates_long_content(self):
        span = make_span(output_content="X" * 5000)
        result = _extract_span_outputs(span)
        assert len(result["content"]) <= 4000

    def test_extracts_extra_attrs(self):
        span = make_span(extra_attrs={"kasal.extra.model": "gpt-4"})
        result = _extract_span_outputs(span)
        assert "model" in result

    def test_empty_when_no_attrs(self):
        span = MagicMock(spec=ReadableSpan)
        span.attributes = None
        result = _extract_span_outputs(span)
        assert result == {}


class TestExtractSpanAttrs:
    def test_only_kasal_attrs(self):
        span = make_span(extra_attrs={"kasal.custom": "value", "other.attr": "ignored"})
        result = _extract_span_attrs(span)
        assert "kasal.custom" in result
        assert "other.attr" not in result

    def test_none_attrs_excluded(self):
        span = MagicMock(spec=ReadableSpan)
        span.attributes = {"kasal.attr": None, "kasal.valid": "ok"}
        result = _extract_span_attrs(span)
        assert "kasal.attr" not in result
        assert "kasal.valid" in result

    def test_empty_dict_when_no_attrs(self):
        span = MagicMock(spec=ReadableSpan)
        span.attributes = None
        result = _extract_span_attrs(span)
        assert result == {}


class TestEventPairsConstants:
    def test_all_start_events_have_end_events(self):
        for start, end in _EVENT_PAIRS.items():
            assert isinstance(start, str)
            assert isinstance(end, str)

    def test_end_to_starts_populated(self):
        assert len(_END_TO_STARTS) > 0

    def test_crew_started_maps_to_crew_completed(self):
        assert "crew_started" in _EVENT_PAIRS
        assert _EVENT_PAIRS["crew_started"] == "crew_completed"


class TestSpanTypes:
    """MLflow span types make the trace UI render each span correctly (and chat
    conversations render for CHAT_MODEL/LLM spans)."""

    def test_span_type_mapping(self):
        assert _span_type_for("llm_call") == "CHAT_MODEL"
        assert _span_type_for("agent_execution") == "AGENT"
        assert _span_type_for("tool_usage") == "TOOL"
        assert _span_type_for("task_started") == "CHAIN"
        assert _span_type_for("knowledge_retrieval_started") == "RETRIEVER"
        assert _span_type_for("memory_write_started") == "MEMORY"
        assert _span_type_for("something_unknown") == "UNKNOWN"

    def test_as_chat_outputs_shapes_assistant_message(self):
        out = _as_chat_outputs("hello world")
        assert out == {
            "choices": [{"message": {"role": "assistant", "content": "hello world"}}]
        }
        assert _as_chat_outputs("") is None
        assert _as_chat_outputs(None) is None

    def test_root_trace_typed_agent(self):
        exporter = make_exporter()
        all_spans = [make_span("s", "crew_started", start_time=100, end_time=200)]
        captured = {}

        mock_root = MagicMock(trace_id="t1", span_id="root1")

        def cap_start_trace(**kwargs):
            captured.update(kwargs)
            return mock_root

        with patch("mlflow.tracking.MlflowClient") as MockClient:
            mock_client = MagicMock()
            MockClient.return_value = mock_client
            mock_client.start_trace.side_effect = cap_start_trace
            exporter._build_mlflow_trace([], [], all_spans)

        assert captured.get("span_type") == "AGENT"

    def test_leaf_llm_span_typed_chat_model_with_chat_outputs(self):
        exporter = make_exporter()
        all_spans = [make_span("s", "crew_started", start_time=100, end_time=900)]

        # An LLM-call leaf span with captured content.
        paired = [
            _PairedSpan(
                name="llm_call",
                start_time=200,
                end_time=300,
                event_type="llm_call",
                agent_name="Alice",
                outputs={"content": "the answer is 42"},
            )
        ]

        start_span_calls = []
        end_span_calls = []
        mock_root = MagicMock(trace_id="t1", span_id="root1")

        with patch("mlflow.tracking.MlflowClient") as MockClient:
            mock_client = MagicMock()
            MockClient.return_value = mock_client
            mock_client.start_trace.return_value = mock_root

            def cap_start_span(**kwargs):
                start_span_calls.append(kwargs)
                return MagicMock(span_id=f"span-{len(start_span_calls)}")

            def cap_end_span(**kwargs):
                end_span_calls.append(kwargs)

            mock_client.start_span.side_effect = cap_start_span
            mock_client.end_span.side_effect = cap_end_span

            exporter._build_mlflow_trace(paired, [], all_spans)

        # The llm_call leaf span must be typed CHAT_MODEL.
        llm_starts = [c for c in start_span_calls if c.get("span_type") == "CHAT_MODEL"]
        assert (
            llm_starts
        ), f"expected a CHAT_MODEL span, got {[c.get('span_type') for c in start_span_calls]}"

        # Its output must be chat-shaped (assistant message), so the UI renders chat.
        chat_ends = [
            c
            for c in end_span_calls
            if isinstance(c.get("outputs"), dict) and "choices" in c["outputs"]
        ]
        assert chat_ends, "expected chat-shaped outputs on the CHAT_MODEL span"
        msg = chat_ends[0]["outputs"]["choices"][0]["message"]
        assert msg["role"] == "assistant"
        assert msg["content"] == "the answer is 42"
