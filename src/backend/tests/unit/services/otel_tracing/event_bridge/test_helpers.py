"""event_bridge module helpers: reading names, descriptions and output off engine events."""

from types import SimpleNamespace

from src.services.otel_tracing.event_bridge import (
    _EVENT_SPAN_MAP,
    _FULL_TASK_DESCRIPTION_MAX,
    _SKIP_EVENTS,
    _get_agent_name,
    _get_full_task_description,
    _get_output,
    _get_task_name,
    _get_tool_name,
    _safe_str,
)

from .support import make_event


class TestSafeStr:
    """Tests for the _safe_str helper function."""

    def test_none_returns_empty_string(self):
        assert _safe_str(None) == ""

    def test_short_string_returned_as_is(self):
        assert _safe_str("hello") == "hello"

    def test_string_at_max_len_boundary(self):
        s = "a" * 500
        assert _safe_str(s) == s
        assert len(_safe_str(s)) == 500

    def test_string_exceeding_default_max_len_is_truncated(self):
        s = "b" * 600
        result = _safe_str(s)
        assert len(result) == 500
        assert result == "b" * 500

    def test_custom_max_len(self):
        s = "c" * 300
        result = _safe_str(s, max_len=100)
        assert len(result) == 100
        assert result == "c" * 100

    def test_custom_max_len_short_string(self):
        result = _safe_str("short", max_len=100)
        assert result == "short"

    def test_non_string_value_converted(self):
        assert _safe_str(42) == "42"
        assert _safe_str(3.14) == "3.14"

    def test_list_value_converted(self):
        result = _safe_str([1, 2, 3])
        assert result == "[1, 2, 3]"


class TestGetAgentName:
    """Tests for the _get_agent_name helper function."""

    def test_agent_role_directly_on_event(self):
        event = make_event(agent_role="Researcher")
        assert _get_agent_name(event) == "Researcher"

    def test_agent_role_from_event_agent_object(self):
        agent = SimpleNamespace(role="Analyst")
        event = make_event(agent=agent)
        assert _get_agent_name(event) == "Analyst"

    def test_agent_role_from_task_agent(self):
        task_agent = SimpleNamespace(role="Writer")
        task = SimpleNamespace(agent=task_agent)
        event = make_event(task=task)
        assert _get_agent_name(event) == "Writer"

    def test_no_agent_returns_empty_string(self):
        event = make_event()
        assert _get_agent_name(event) == ""

    def test_agent_role_takes_priority_over_agent_object(self):
        agent = SimpleNamespace(role="SecondChoice")
        event = make_event(agent_role="FirstChoice", agent=agent)
        assert _get_agent_name(event) == "FirstChoice"

    def test_agent_object_without_role_attribute(self):
        agent = SimpleNamespace(name="NoRoleAgent")
        event = make_event(agent=agent)
        assert _get_agent_name(event) == ""

    def test_agent_object_with_empty_role(self):
        agent = SimpleNamespace(role="")
        event = make_event(agent=agent)
        # empty role is falsy, so falls through to task.agent.role
        assert _get_agent_name(event) == ""

    def test_agent_object_with_none_role(self):
        agent = SimpleNamespace(role=None)
        event = make_event(agent=agent)
        assert _get_agent_name(event) == ""

    def test_task_without_agent(self):
        task = SimpleNamespace()
        event = make_event(task=task)
        assert _get_agent_name(event) == ""

    def test_task_agent_with_empty_role(self):
        task_agent = SimpleNamespace(role="")
        task = SimpleNamespace(agent=task_agent)
        event = make_event(task=task)
        assert _get_agent_name(event) == ""

    def test_task_agent_with_none_role(self):
        task_agent = SimpleNamespace(role=None)
        task = SimpleNamespace(agent=task_agent)
        event = make_event(task=task)
        assert _get_agent_name(event) == ""


class TestGetTaskName:
    """Tests for the _get_task_name helper function."""

    def test_task_name_directly_on_event(self):
        event = make_event(task_name="Write report")
        result = _get_task_name(event)
        assert result == "Write report"

    def test_task_name_truncated_via_safe_str(self):
        long_name = "x" * 600
        event = make_event(task_name=long_name)
        result = _get_task_name(event)
        assert len(result) == 500

    def test_task_description_from_task_object(self):
        task = SimpleNamespace(description="Analyze data", name="analysis")
        event = make_event(task=task)
        result = _get_task_name(event)
        assert result == "Analyze data"

    def test_task_name_from_task_object_when_no_description(self):
        task = SimpleNamespace(description=None, name="fallback_name")
        event = make_event(task=task)
        result = _get_task_name(event)
        assert result == "fallback_name"

    def test_task_object_without_description_or_name(self):
        task = SimpleNamespace(description=None, name=None)
        event = make_event(task=task)
        result = _get_task_name(event)
        assert result == ""

    def test_no_task_returns_empty_string(self):
        event = make_event()
        result = _get_task_name(event)
        assert result == ""

    def test_task_name_takes_priority_over_task_object(self):
        task = SimpleNamespace(description="ignored", name="also_ignored")
        event = make_event(task_name="priority_name", task=task)
        result = _get_task_name(event)
        assert result == "priority_name"

    def test_task_object_with_empty_description_falls_to_name(self):
        task = SimpleNamespace(description="", name="backup")
        event = make_event(task=task)
        result = _get_task_name(event)
        # description="" is falsy, falls through to name
        assert result == "backup"

    def test_task_object_with_empty_description_and_empty_name(self):
        task = SimpleNamespace(description="", name="")
        event = make_event(task=task)
        result = _get_task_name(event)
        assert result == ""


class TestGetFullTaskDescription:
    """Tests for the _get_full_task_description helper function."""

    def test_keeps_text_that_get_task_name_would_truncate(self):
        long_description = "x" * 600
        task = SimpleNamespace(description=long_description, name="analysis")
        event = make_event(task=task)
        assert len(_get_task_name(event)) == 500
        assert _get_full_task_description(event) == long_description

    def test_falls_back_to_task_name_when_no_task_object(self):
        event = make_event(task_name="y" * 600)
        assert _get_full_task_description(event) == "y" * 600

    def test_bounded_so_a_runaway_description_cannot_bloat_the_row(self):
        event = make_event(task_name="z" * (_FULL_TASK_DESCRIPTION_MAX + 100))
        assert len(_get_full_task_description(event)) == _FULL_TASK_DESCRIPTION_MAX

    def test_no_task_returns_empty_string(self):
        assert _get_full_task_description(make_event()) == ""


class TestGetToolName:
    """Tests for the _get_tool_name helper function."""

    def test_tool_name_attribute(self):
        event = make_event(tool_name="search_web")
        assert _get_tool_name(event) == "search_web"

    def test_tool_attribute_fallback(self):
        event = make_event(tool_name=None, tool="code_interpreter")
        assert _get_tool_name(event) == "code_interpreter"

    def test_tool_name_empty_falls_to_tool(self):
        event = make_event(tool_name="", tool="fallback_tool")
        assert _get_tool_name(event) == "fallback_tool"

    def test_no_tool_returns_empty(self):
        event = make_event()
        assert _get_tool_name(event) == ""

    def test_both_none_returns_empty(self):
        event = make_event(tool_name=None, tool=None)
        assert _get_tool_name(event) == ""

    def test_long_tool_name_truncated_to_200(self):
        long_name = "t" * 300
        event = make_event(tool_name=long_name)
        result = _get_tool_name(event)
        assert len(result) == 200


class TestGetOutput:
    """Tests for the _get_output helper function."""

    def test_output_attribute(self):
        event = make_event(output="task output")
        assert _get_output(event) == "task output"

    def test_result_attribute(self):
        event = make_event(result="task result")
        assert _get_output(event) == "task result"

    def test_response_attribute(self):
        event = make_event(response="api response")
        assert _get_output(event) == "api response"

    def test_content_attribute(self):
        event = make_event(content="message content")
        assert _get_output(event) == "message content"

    def test_message_attribute(self):
        event = make_event(message="error message")
        assert _get_output(event) == "error message"

    def test_priority_order_output_first(self):
        event = make_event(output="first", result="second", message="third")
        assert _get_output(event) == "first"

    def test_priority_order_result_second(self):
        event = make_event(result="second", response="third")
        assert _get_output(event) == "second"

    def test_no_output_returns_empty(self):
        event = make_event()
        assert _get_output(event) == ""

    def test_output_does_not_truncate_large_content(self):
        """_get_output uses str() not _safe_str, so no truncation occurs."""
        large = "x" * 6000
        event = make_event(output=large)
        result = _get_output(event)
        assert len(result) == 6000
        assert result == large

    def test_output_with_none_value_skipped(self):
        """An attribute explicitly set to None should be skipped."""
        event = make_event(output=None, result="fallback")
        assert _get_output(event) == "fallback"

    def test_output_with_zero_value_not_skipped(self):
        """Zero is not None, so it should be returned as '0'."""
        event = make_event(output=0)
        assert _get_output(event) == "0"

    def test_output_with_empty_string_not_skipped(self):
        """Empty string is not None, so it should be returned."""
        event = make_event(output="")
        assert _get_output(event) == ""

    def test_results_attribute(self):
        event = make_event(results=["item1", "item2"])
        assert _get_output(event) == "['item1', 'item2']"

    def test_value_attribute(self):
        event = make_event(value="saved memory value")
        assert _get_output(event) == "saved memory value"

    def test_memory_content_attribute(self):
        event = make_event(memory_content="aggregated memory response")
        assert _get_output(event) == "aggregated memory response"

    def test_priority_results_before_response(self):
        """results should take priority over response."""
        event = make_event(results=["r1"], response="ignored")
        assert _get_output(event) == "['r1']"

    def test_priority_value_after_message(self):
        """value comes after message in priority."""
        event = make_event(message="msg", value="val")
        assert _get_output(event) == "msg"

    def test_memory_content_last_resort(self):
        """memory_content is last in priority chain."""
        event = make_event(memory_content="mem")
        assert _get_output(event) == "mem"


class TestModuleConstants:
    """Tests for module-level constants and mappings."""

    def test_event_span_map_has_expected_entries(self):
        assert "CrewKickoffStartedEvent" in _EVENT_SPAN_MAP
        assert "TaskFailedEvent" in _EVENT_SPAN_MAP
        assert "ToolUsageErrorEvent" in _EVENT_SPAN_MAP
        assert "LLMCallCompletedEvent" in _EVENT_SPAN_MAP

    def test_event_span_map_values_are_tuples(self):
        for key, value in _EVENT_SPAN_MAP.items():
            assert isinstance(value, tuple), f"{key} value is not a tuple"
            assert len(value) == 2, f"{key} tuple does not have 2 elements"
            assert isinstance(value[0], str), f"{key} span_name is not str"
            assert isinstance(value[1], str), f"{key} event_type is not str"

    def test_skip_events_contains_llm_stream_chunk(self):
        assert "LLMStreamChunkEvent" in _SKIP_EVENTS

    def test_skip_events_is_set(self):
        assert isinstance(_SKIP_EVENTS, set)
