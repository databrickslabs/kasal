"""_extract_trace_metadata and the edge cases of the span-reading helpers."""

from src.services.otel_tracing.db_exporter import (
    _extract_event_context,
    _extract_event_source,
    _extract_event_type,
    _extract_output,
    _extract_trace_metadata,
)

from .support import make_readable_span


class TestExtractTraceMetadata:
    """Tests for _extract_trace_metadata with all branches."""

    def test_kasal_extra_prefix(self):
        span = make_readable_span(
            attributes={
                "kasal.extra.custom_field": "custom_value",
                "kasal.extra.another": 42,
            }
        )
        result = _extract_trace_metadata(span)
        assert result["custom_field"] == "custom_value"
        assert result["another"] == 42

    def test_kasal_extra_none_value_skipped(self):
        span = make_readable_span(attributes={"kasal.extra.nope": None})
        result = _extract_trace_metadata(span)
        assert "nope" not in result

    def test_crew_instrumentor_ids(self):
        span = make_readable_span(
            attributes={
                "crew_key": "ck-123",
                "crew_id": "cid-456",
                "task_key": "tk-789",
                "task_id": "tid-012",
                "flow_id": "fid-345",
            }
        )
        result = _extract_trace_metadata(span)
        assert result["crew_key"] == "ck-123"
        assert result["crew_id"] == "cid-456"
        assert result["task_key"] == "tk-789"
        assert result["task_id"] == "tid-012"
        assert result["flow_id"] == "fid-345"

    def test_crew_id_not_overwritten_by_attrs_if_already_in_kasal_extra(self):
        """If kasal.extra.crew_id is set, attrs crew_id should NOT overwrite."""
        span = make_readable_span(
            attributes={
                "kasal.extra.crew_id": "from-extra",
                "crew_id": "from-attrs",
            }
        )
        result = _extract_trace_metadata(span)
        assert result["crew_id"] == "from-extra"

    def test_openinference_span_kind(self):
        span = make_readable_span(attributes={"openinference.span.kind": "AGENT"})
        result = _extract_trace_metadata(span)
        assert result["span_kind"] == "AGENT"

    def test_graph_node_parent_id(self):
        span = make_readable_span(attributes={"graph.node.parent_id": "parent-node-1"})
        result = _extract_trace_metadata(span)
        assert result["parent_agent_role"] == "parent-node-1"

    def test_tool_parameters_json(self):
        span = make_readable_span(attributes={"tool.parameters": '{"param1": "val1"}'})
        result = _extract_trace_metadata(span)
        assert result["tool_parameters"] == {"param1": "val1"}

    def test_tool_parameters_non_json(self):
        span = make_readable_span(attributes={"tool.parameters": "plain text"})
        result = _extract_trace_metadata(span)
        assert result["tool_parameters"] == "plain text"

    def test_crew_agents_json(self):
        span = make_readable_span(attributes={"crew_agents": '["agent1", "agent2"]'})
        result = _extract_trace_metadata(span)
        assert result["crew_agents"] == ["agent1", "agent2"]

    def test_crew_tasks_json(self):
        span = make_readable_span(attributes={"crew_tasks": '["task1"]'})
        result = _extract_trace_metadata(span)
        assert result["crew_tasks"] == ["task1"]

    def test_crew_inputs_json(self):
        span = make_readable_span(attributes={"crew_inputs": '{"topic": "AI"}'})
        result = _extract_trace_metadata(span)
        assert result["crew_inputs"] == {"topic": "AI"}

    def test_flow_inputs_json(self):
        span = make_readable_span(attributes={"flow_inputs": '{"step": 1}'})
        result = _extract_trace_metadata(span)
        assert result["flow_inputs"] == {"step": 1}

    def test_formatted_description_not_truncated(self):
        """CRITICAL: formatted_description must NOT be truncated in metadata."""
        long_val = "X" * 2000
        span = make_readable_span(attributes={"formatted_description": long_val})
        result = _extract_trace_metadata(span)
        assert result["formatted_description"] == long_val
        assert len(result["formatted_description"]) == 2000

    def test_formatted_expected_output_not_truncated(self):
        """CRITICAL: formatted_expected_output must NOT be truncated in metadata."""
        long_val = "Y" * 1800
        span = make_readable_span(attributes={"formatted_expected_output": long_val})
        result = _extract_trace_metadata(span)
        assert result["formatted_expected_output"] == long_val
        assert len(result["formatted_expected_output"]) == 1800

    def test_no_attributes(self):
        span = make_readable_span(attributes=None)
        result = _extract_trace_metadata(span)
        assert result == {}

    def test_empty_attributes(self):
        span = make_readable_span(attributes={})
        result = _extract_trace_metadata(span)
        assert result == {}

    def test_flow_id_only(self):
        span = make_readable_span(attributes={"flow_id": "f-100"})
        result = _extract_trace_metadata(span)
        assert result["flow_id"] == "f-100"

    def test_combined_metadata(self):
        """Multiple metadata sources combined into one dict."""
        span = make_readable_span(
            attributes={
                "kasal.extra.custom": "val",
                "crew_key": "ck-1",
                "openinference.span.kind": "CHAIN",
                "graph.node.parent_id": "parent-x",
                "tool.parameters": '{"a": 1}',
                "crew_agents": '["a1"]',
                "formatted_description": "desc",
                "formatted_expected_output": "output",
            }
        )
        result = _extract_trace_metadata(span)
        assert result["custom"] == "val"
        assert result["crew_key"] == "ck-1"
        assert result["span_kind"] == "CHAIN"
        assert result["parent_agent_role"] == "parent-x"
        assert result["tool_parameters"] == {"a": 1}
        assert result["crew_agents"] == ["a1"]
        assert result["formatted_description"] == "desc"
        assert result["formatted_expected_output"] == "output"


class TestExtractEventTypeEdgeCases:
    """Additional edge case tests for _extract_event_type."""

    def test_name_with_execute_core_and_other_text(self):
        span = make_readable_span(name="MyAgent._execute_core.subtask")
        assert _extract_event_type(span) == "agent_execution"

    def test_name_with_execute_task_and_other_text(self):
        span = make_readable_span(name="SomeModule.execute_task.step")
        assert _extract_event_type(span) == "agent_execution"

    def test_name_only_dots(self):
        span = make_readable_span(name="a.b.c", attributes={})
        assert _extract_event_type(span) == "a_b_c"


class TestExtractEventSourceEdgeCases:
    """Additional edge case tests for _extract_event_source."""

    def test_flow_in_name_case_insensitive(self):
        span = make_readable_span(name="MyFlow.step1", attributes={})
        assert _extract_event_source(span) == "flow"

    def test_crew_in_name_case_insensitive(self):
        span = make_readable_span(name="TestCrew.run", attributes={})
        assert _extract_event_source(span) == "crew"

    def test_kickoff_suffix_takes_lower_priority_than_crew_name(self):
        """If name contains 'crew' and ends with .kickoff, 'crew' branch hits first."""
        span = make_readable_span(name="crew.kickoff", attributes={})
        # "crew" in name.lower() is True, so returns "crew" from that branch
        assert _extract_event_source(span) == "crew"

    def test_kickoff_suffix_without_crew_or_flow(self):
        """Name ends in .kickoff but doesn't contain 'crew' or 'flow'."""
        span = make_readable_span(name="MyApp.kickoff", attributes={})
        assert _extract_event_source(span) == "crew"


class TestExtractEventContextEdgeCases:
    """Additional edge cases for _extract_event_context."""

    def test_kasal_task_name_truncation(self):
        long_val = "Z" * 600
        span = make_readable_span(attributes={"kasal.task_name": long_val})
        result = _extract_event_context(span)
        assert len(result) == 500

    def test_task_description_truncation(self):
        long_val = "W" * 600
        span = make_readable_span(attributes={"task.description": long_val})
        result = _extract_event_context(span)
        assert len(result) == 500

    def test_none_span_name_returns_empty(self):
        span = make_readable_span(name=None, attributes={})
        # span.name or "" => ""
        result = _extract_event_context(span)
        assert result == ""


class TestExtractOutputEdgeCases:
    """Additional edge cases for _extract_output."""

    def test_output_value_without_kasal_output(self):
        """output.value used when kasal.output_content is not present."""
        span = make_readable_span(attributes={"output.value": "from instrumentor"})
        result = _extract_output(span)
        assert result["content"] == "from instrumentor"

    def test_crewai_output_lowest_priority(self):
        """crewai.output only used when others are absent."""
        span = make_readable_span(attributes={"crewai.output": "crew result"})
        result = _extract_output(span)
        assert result["content"] == "crew result"

    def test_no_content_keys(self):
        """When no content keys are present, no 'content' key in output."""
        span = make_readable_span(
            attributes={"input.value": "just input"},
            start_time=None,
            end_time=None,
        )
        result = _extract_output(span)
        assert "content" not in result
        assert result["input"] == "just input"

    def test_no_extra_data_when_no_kasal_extra(self):
        span = make_readable_span(attributes={"kasal.output_content": "data"})
        result = _extract_output(span)
        assert "extra_data" not in result

    def test_duration_precision(self):
        """Check duration_ms rounding to 2 decimal places."""
        # (end - start) / 1_000_000 = 1_333_333 / 1_000_000 = 1.333333
        # round(1.333333, 2) = 1.33
        span = make_readable_span(
            start_time=1_000_000_000,
            end_time=1_001_333_333,
        )
        result = _extract_output(span)
        assert result["duration_ms"] == 1.33


class TestExtractTraceMetadataEdgeCases:
    """Additional edge cases for _extract_trace_metadata."""

    def test_tool_parameters_not_string(self):
        """Non-string tool.parameters passed through _safe_json_parse."""
        span = make_readable_span(attributes={"tool.parameters": {"already": "dict"}})
        result = _extract_trace_metadata(span)
        assert result["tool_parameters"] == {"already": "dict"}

    def test_crew_agents_non_json(self):
        span = make_readable_span(attributes={"crew_agents": "not json"})
        result = _extract_trace_metadata(span)
        assert result["crew_agents"] == "not json"

    def test_all_instrumentor_ids_absent(self):
        span = make_readable_span(attributes={})
        result = _extract_trace_metadata(span)
        for key in ("crew_key", "crew_id", "task_key", "task_id", "flow_id"):
            assert key not in result

    def test_formatted_description_1500_chars_not_truncated(self):
        """Verify strings > 1500 chars are NOT truncated."""
        val = "M" * 1500
        span = make_readable_span(attributes={"formatted_description": val})
        result = _extract_trace_metadata(span)
        assert len(result["formatted_description"]) == 1500
        assert result["formatted_description"] == val

    def test_formatted_expected_output_1500_chars_not_truncated(self):
        """Verify strings > 1500 chars are NOT truncated."""
        val = "N" * 1500
        span = make_readable_span(attributes={"formatted_expected_output": val})
        result = _extract_trace_metadata(span)
        assert len(result["formatted_expected_output"]) == 1500
        assert result["formatted_expected_output"] == val

    def test_formatted_fields_3000_chars_not_truncated(self):
        """Verify extremely long strings (3000 chars) are NOT truncated."""
        long_desc = "P" * 3000
        long_output = "Q" * 3000
        span = make_readable_span(
            attributes={
                "formatted_description": long_desc,
                "formatted_expected_output": long_output,
            }
        )
        result = _extract_trace_metadata(span)
        assert len(result["formatted_description"]) == 3000
        assert len(result["formatted_expected_output"]) == 3000

    def test_falsy_crew_key_not_added(self):
        """Empty string or 0 for crew_key should not be added."""
        span = make_readable_span(attributes={"crew_key": ""})
        result = _extract_trace_metadata(span)
        assert "crew_key" not in result

    def test_kasal_extra_with_zero_value_included(self):
        """Zero is a valid value (not None), so it should be included."""
        span = make_readable_span(attributes={"kasal.extra.count": 0})
        result = _extract_trace_metadata(span)
        assert result["count"] == 0
