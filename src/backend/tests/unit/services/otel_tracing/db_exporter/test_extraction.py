"""db_exporter helpers: reading event type, source, context and output off a span."""

import json
from uuid import UUID

import pytest

from src.services.otel_tracing.db_exporter import (
    SPAN_NAME_MAP,
    UUIDEncoder,
    _extract_event_context,
    _extract_event_source,
    _extract_event_type,
    _extract_output,
    _safe_json_parse,
    _span_to_hex,
)

from .support import make_readable_span


class TestUUIDEncoder:
    """Tests for the UUIDEncoder JSON encoder."""

    def test_uuid_serialized_to_string(self):
        test_uuid = UUID("12345678-1234-5678-9012-123456789012")
        result = json.dumps({"id": test_uuid}, cls=UUIDEncoder)
        parsed = json.loads(result)
        assert parsed["id"] == "12345678-1234-5678-9012-123456789012"

    def test_non_uuid_raises_type_error(self):
        """super().default() raises TypeError for non-serializable objects."""
        encoder = UUIDEncoder()
        with pytest.raises(TypeError):
            encoder.default(object())

    def test_standard_types_pass_through(self):
        """Standard JSON-serializable types work normally."""
        data = {"str": "hello", "int": 42, "float": 3.14, "bool": True, "none": None}
        result = json.dumps(data, cls=UUIDEncoder)
        parsed = json.loads(result)
        assert parsed == data

    def test_nested_uuid(self):
        test_uuid = UUID("abcdef12-3456-7890-abcd-ef1234567890")
        data = {"outer": {"inner_id": test_uuid}}
        result = json.dumps(data, cls=UUIDEncoder)
        parsed = json.loads(result)
        assert parsed["outer"]["inner_id"] == "abcdef12-3456-7890-abcd-ef1234567890"


class TestSpanToHex:
    """Tests for the _span_to_hex helper function."""

    def test_zero(self):
        assert _span_to_hex(0) == "0000000000000000"

    def test_small_integer(self):
        assert _span_to_hex(255) == "00000000000000ff"

    def test_large_integer(self):
        assert _span_to_hex(0xDEADBEEFCAFE) == "0000deadbeefcafe"

    def test_max_16_hex_digits(self):
        val = 0xFFFFFFFFFFFFFFFF
        assert _span_to_hex(val) == "ffffffffffffffff"

    def test_one(self):
        assert _span_to_hex(1) == "0000000000000001"


class TestExtractEventType:
    """Tests for _extract_event_type with all branching paths."""

    def test_explicit_kasal_event_type_attribute(self):
        span = make_readable_span(
            name="anything",
            attributes={"kasal.event_type": "custom_event"},
        )
        assert _extract_event_type(span) == "custom_event"

    def test_span_name_exact_match_in_map(self):
        for span_name, expected_type in SPAN_NAME_MAP.items():
            span = make_readable_span(name=span_name)
            assert _extract_event_type(span) == expected_type

    def test_span_name_startswith_match(self):
        """A span name that starts with a map key should match."""
        span = make_readable_span(name="kasal.crew.kickoff.extra_suffix")
        assert _extract_event_type(span) == "crew_started"

    def test_execute_core_pattern(self):
        span = make_readable_span(name="AgentName._execute_core")
        assert _extract_event_type(span) == "agent_execution"

    def test_execute_task_pattern(self):
        span = make_readable_span(name="SomeAgent.execute_task")
        assert _extract_event_type(span) == "agent_execution"

    def test_kickoff_suffix(self):
        span = make_readable_span(name="MyCrew.kickoff")
        assert _extract_event_type(span) == "crew_execution"

    def test_unknown_name_fallback_with_dots(self):
        span = make_readable_span(name="some.custom.span")
        assert _extract_event_type(span) == "some_custom_span"

    def test_empty_name_returns_unknown(self):
        span = make_readable_span(name="")
        assert _extract_event_type(span) == "unknown"

    def test_none_name_returns_unknown(self):
        span = make_readable_span(name=None)
        # span.name is None; name = span.name or "" => ""
        assert _extract_event_type(span) == "unknown"

    def test_no_attributes(self):
        span = make_readable_span(name="kasal.tool.execute", attributes=None)
        assert _extract_event_type(span) == "tool_usage"

    def test_explicit_event_type_takes_priority_over_span_name(self):
        span = make_readable_span(
            name="kasal.crew.kickoff",
            attributes={"kasal.event_type": "override"},
        )
        assert _extract_event_type(span) == "override"


class TestExtractEventSource:
    """Tests for _extract_event_source with all attribute fallbacks."""

    def test_crewai_agent_role(self):
        span = make_readable_span(attributes={"crewai.agent.role": "Researcher"})
        assert _extract_event_source(span) == "Researcher"

    def test_kasal_agent_name(self):
        span = make_readable_span(attributes={"kasal.agent_name": "DataAnalyst"})
        assert _extract_event_source(span) == "DataAnalyst"

    def test_agent_role_attribute(self):
        span = make_readable_span(attributes={"agent.role": "Writer"})
        assert _extract_event_source(span) == "Writer"

    def test_graph_node_id(self):
        span = make_readable_span(attributes={"graph.node.id": "node-42"})
        assert _extract_event_source(span) == "node-42"

    def test_crew_in_name(self):
        span = make_readable_span(name="kasal.crew.kickoff", attributes={})
        assert _extract_event_source(span) == "crew"

    def test_flow_in_name(self):
        span = make_readable_span(name="kasal.flow.started", attributes={})
        assert _extract_event_source(span) == "flow"

    def test_kickoff_suffix(self):
        span = make_readable_span(name="MyCrew.kickoff", attributes={})
        assert _extract_event_source(span) == "crew"

    def test_system_fallback(self):
        span = make_readable_span(name="random.span.name", attributes={})
        assert _extract_event_source(span) == "System"

    def test_no_attributes(self):
        span = make_readable_span(name="unrelated", attributes=None)
        assert _extract_event_source(span) == "System"

    def test_empty_name_system_fallback(self):
        span = make_readable_span(name="", attributes={})
        assert _extract_event_source(span) == "System"

    def test_priority_order_first_match_wins(self):
        """crewai.agent.role should win over kasal.agent_name."""
        span = make_readable_span(
            attributes={
                "crewai.agent.role": "FirstMatch",
                "kasal.agent_name": "SecondMatch",
            }
        )
        assert _extract_event_source(span) == "FirstMatch"


class TestExtractEventContext:
    """Tests for _extract_event_context with all attribute fallbacks."""

    def test_crewai_task_description(self):
        span = make_readable_span(
            attributes={"crewai.task.description": "Research topic X"}
        )
        assert _extract_event_context(span) == "Research topic X"

    def test_truncation_to_500_chars(self):
        long_desc = "A" * 800
        span = make_readable_span(attributes={"crewai.task.description": long_desc})
        result = _extract_event_context(span)
        assert len(result) == 500
        assert result == "A" * 500

    def test_kasal_task_name(self):
        span = make_readable_span(attributes={"kasal.task_name": "my_task"})
        assert _extract_event_context(span) == "my_task"

    def test_task_description(self):
        span = make_readable_span(attributes={"task.description": "Do something"})
        assert _extract_event_context(span) == "Do something"

    def test_formatted_description(self):
        span = make_readable_span(
            attributes={"formatted_description": "Formatted task"}
        )
        assert _extract_event_context(span) == "Formatted task"

    def test_tool_name_fallback(self):
        span = make_readable_span(attributes={"tool.name": "SearchTool"})
        assert _extract_event_context(span) == "tool:SearchTool"

    def test_crewai_tool_name_fallback(self):
        span = make_readable_span(attributes={"crewai.tool.name": "WebSearch"})
        assert _extract_event_context(span) == "tool:WebSearch"

    def test_kasal_tool_name_fallback(self):
        span = make_readable_span(attributes={"kasal.tool_name": "MyTool"})
        assert _extract_event_context(span) == "tool:MyTool"

    def test_span_name_fallback(self):
        span = make_readable_span(name="fallback.span", attributes={})
        assert _extract_event_context(span) == "fallback.span"

    def test_empty_name_fallback(self):
        span = make_readable_span(name="", attributes={})
        assert _extract_event_context(span) == ""

    def test_no_attributes(self):
        span = make_readable_span(name="test.span", attributes=None)
        assert _extract_event_context(span) == "test.span"

    def test_priority_order(self):
        """crewai.task.description wins over tool.name."""
        span = make_readable_span(
            attributes={
                "crewai.task.description": "Winner",
                "tool.name": "Loser",
            }
        )
        assert _extract_event_context(span) == "Winner"

    def test_formatted_description_truncated_in_event_context(self):
        """formatted_description is truncated to 500 in _extract_event_context."""
        long_val = "B" * 700
        span = make_readable_span(attributes={"formatted_description": long_val})
        result = _extract_event_context(span)
        assert len(result) == 500


class TestSafeJsonParse:
    """Tests for _safe_json_parse helper."""

    def test_valid_json_string(self):
        result = _safe_json_parse('{"key": "value"}')
        assert result == {"key": "value"}

    def test_valid_json_list(self):
        result = _safe_json_parse("[1, 2, 3]")
        assert result == [1, 2, 3]

    def test_invalid_json_string(self):
        result = _safe_json_parse("not json at all")
        assert result == "not json at all"

    def test_non_string_input_integer(self):
        result = _safe_json_parse(42)
        assert result == 42

    def test_non_string_input_list(self):
        data = [1, 2, 3]
        result = _safe_json_parse(data)
        assert result == [1, 2, 3]

    def test_non_string_input_none(self):
        result = _safe_json_parse(None)
        assert result is None

    def test_empty_string(self):
        """Empty string is not valid JSON; returned as-is."""
        result = _safe_json_parse("")
        assert result == ""

    def test_partial_json(self):
        result = _safe_json_parse('{"key": ')
        assert result == '{"key": '


class TestExtractOutput:
    """Tests for _extract_output with all attribute branches."""

    def test_kasal_output_content(self):
        span = make_readable_span(attributes={"kasal.output_content": "result data"})
        result = _extract_output(span)
        assert result["content"] == "result data"

    def test_output_value_fallback(self):
        span = make_readable_span(attributes={"output.value": "output val"})
        result = _extract_output(span)
        assert result["content"] == "output val"

    def test_crewai_output_fallback(self):
        span = make_readable_span(attributes={"crewai.output": "crewai result"})
        result = _extract_output(span)
        assert result["content"] == "crewai result"

    def test_content_priority(self):
        """kasal.output_content takes priority over output.value."""
        span = make_readable_span(
            attributes={
                "kasal.output_content": "kasal_wins",
                "output.value": "output_loses",
            }
        )
        result = _extract_output(span)
        assert result["content"] == "kasal_wins"

    def test_input_value(self):
        span = make_readable_span(attributes={"input.value": "my input"})
        result = _extract_output(span)
        assert result["input"] == "my input"

    def test_duration_ms_computed(self):
        span = make_readable_span(
            start_time=1_000_000_000,
            end_time=2_500_000_000,
        )
        result = _extract_output(span)
        assert result["duration_ms"] == 1500.0

    def test_no_duration_when_no_start_time(self):
        span = make_readable_span(start_time=None, end_time=2_000_000_000)
        result = _extract_output(span)
        assert "duration_ms" not in result

    def test_no_duration_when_no_end_time(self):
        span = make_readable_span(start_time=1_000_000_000, end_time=None)
        result = _extract_output(span)
        assert "duration_ms" not in result

    def test_tool_name(self):
        span = make_readable_span(attributes={"tool.name": "SearchTool"})
        result = _extract_output(span)
        assert result["tool_name"] == "SearchTool"

    def test_tool_description_truncated_to_300(self):
        long_desc = "D" * 500
        span = make_readable_span(attributes={"tool.description": long_desc})
        result = _extract_output(span)
        assert len(result["tool_description"]) == 300

    def test_tool_description_short(self):
        span = make_readable_span(attributes={"tool.description": "Short desc"})
        result = _extract_output(span)
        assert result["tool_description"] == "Short desc"

    def test_extra_data_fields(self):
        span = make_readable_span(
            attributes={
                "kasal.extra.model_name": "gpt-4",
                "kasal.extra.token_count": 150,
            }
        )
        result = _extract_output(span)
        assert result["extra_data"]["model_name"] == "gpt-4"
        assert result["extra_data"]["token_count"] == 150

    def test_empty_output_fallback_to_span_name(self):
        span = make_readable_span(
            name="my.fallback.span",
            attributes={},
            start_time=None,
            end_time=None,
        )
        result = _extract_output(span)
        assert result == {"content": "my.fallback.span"}

    def test_no_attributes(self):
        span = make_readable_span(
            name="fallback.name",
            attributes=None,
            start_time=None,
            end_time=None,
        )
        result = _extract_output(span)
        assert result == {"content": "fallback.name"}


class TestSpanNameMap:
    """Verify SPAN_NAME_MAP constants are correct."""

    def test_map_is_not_empty(self):
        assert len(SPAN_NAME_MAP) > 0

    def test_all_values_are_strings(self):
        for key, val in SPAN_NAME_MAP.items():
            assert isinstance(key, str), f"Key {key} is not a string"
            assert isinstance(val, str), f"Value {val} for key {key} is not a string"

    def test_known_entries(self):
        assert SPAN_NAME_MAP["kasal.crew.kickoff"] == "crew_started"
        assert SPAN_NAME_MAP["kasal.flow.started"] == "flow_started"
        assert (
            SPAN_NAME_MAP["kasal.hitl.feedback_requested"] == "hitl_feedback_requested"
        )

    def test_all_crewai_entries_present(self):
        expected_crewai = [
            "kasal.crew.kickoff",
            "kasal.crew.complete",
            "kasal.task.execute",
            "kasal.task.complete",
            "kasal.task.fail",
            "kasal.agent.execute",
            "kasal.agent.complete",
            "kasal.tool.execute",
            "kasal.tool.complete",
            "kasal.tool.error",
            "kasal.llm.call",
            "kasal.llm.complete",
        ]
        for key in expected_crewai:
            assert key in SPAN_NAME_MAP
