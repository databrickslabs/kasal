"""Span attributes for task, agent, crew, context, flow, operation and error events."""

from types import SimpleNamespace

from src.services.otel_tracing.event_bridge import OTelEventBridge

from .support import make_event, make_tracer


class TestSetExtraAttributesTask:
    """Tests for task identification branches in _set_extra_attributes."""

    def test_task_id_directly_on_event(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tid")

        event = make_event(task_id="tid-001")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.task_id", "tid-001")

    def test_task_name_directly_on_event(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tname")

        event = make_event(task_name="My task")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.task_name", "My task")

    def test_task_name_truncated_to_200(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tname200")

        long_name = "n" * 300
        event = make_event(task_name=long_name)
        bridge._set_extra_attributes(span, event)

        name_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.task_name"
        ]
        assert len(name_calls) == 1
        assert len(name_calls[0][0][1]) == 200

    def test_task_object_provides_id_when_no_task_id(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tobj-id")

        task = SimpleNamespace(id="task-obj-id", description=None, name=None)
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.task_id", "task-obj-id")

    def test_task_object_does_not_override_direct_task_id(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tid-prio")

        task = SimpleNamespace(id="ignored-id", description=None, name=None)
        event = make_event(task_id="direct-id", task=task)
        bridge._set_extra_attributes(span, event)

        id_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.task_id"
        ]
        assert len(id_calls) == 1
        assert id_calls[0][0][1] == "direct-id"

    def test_task_object_provides_description_when_no_task_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tobj-desc")

        task = SimpleNamespace(description="Task desc", name="ignored")
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        name_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.task_name"
        ]
        assert len(name_calls) == 1
        assert name_calls[0][0][1] == "Task desc"

    def test_task_object_provides_name_when_no_description(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tobj-name")

        task = SimpleNamespace(description=None, name="Fallback name")
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        name_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.task_name"
        ]
        assert len(name_calls) == 1
        assert name_calls[0][0][1] == "Fallback name"

    def test_task_object_does_not_override_direct_task_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tname-prio")

        task = SimpleNamespace(description="ignored desc", name="ignored")
        event = make_event(task_name="direct-name", task=task)
        bridge._set_extra_attributes(span, event)

        name_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.task_name"
        ]
        assert len(name_calls) == 1
        assert name_calls[0][0][1] == "direct-name"

    def test_task_object_no_resolved_name_or_description(self):
        """Task object with no description, no name, no id -- nothing extra set for those."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tobj-empty")

        task = SimpleNamespace(description=None, name=None)
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.task_name" not in attr_keys

    def test_kasal_task_id_from_task_object(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-kasal-tid")

        task = SimpleNamespace(
            description=None, name=None, _kasal_task_id="frontend-uuid"
        )
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.frontend_task_id", "frontend-uuid"
        )

    def test_no_kasal_task_id_when_absent(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-no-kasal-tid")

        task = SimpleNamespace(description=None, name=None)
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.frontend_task_id" not in attr_keys

    def test_task_object_with_id_none(self):
        """task.id is None when task_id is also not set -- should not set task_id."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tid-none")

        task = SimpleNamespace(id=None, description=None, name=None)
        event = make_event(task=task)
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.task_id" not in attr_keys


class TestSetExtraAttributesAgent:
    """Tests for agent identification branches in _set_extra_attributes."""

    def test_agent_role_on_event(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-arole")

        event = make_event(agent_role="Researcher")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.agent_role", "Researcher")

    def test_agent_id_on_event(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-aid")

        event = make_event(agent_id="agent-uuid-123")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.agent_id", "agent-uuid-123")

    def test_agent_role_fallback_from_agent_object(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-arole-fb")

        agent = SimpleNamespace(role="Fallback Agent")
        event = make_event(agent=agent)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.agent_role", "Fallback Agent")

    def test_agent_role_direct_takes_priority_over_fallback(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-arole-prio")

        agent = SimpleNamespace(role="Ignored Role")
        event = make_event(agent_role="Direct Role", agent=agent)
        bridge._set_extra_attributes(span, event)

        role_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.agent_role"
        ]
        assert len(role_calls) == 1
        assert role_calls[0][0][1] == "Direct Role"

    def test_agent_object_without_role_no_fallback(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-arole-norole")

        agent = SimpleNamespace(name="No Role Agent")
        event = make_event(agent=agent)
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.agent_role" not in attr_keys

    def test_agent_object_with_none_role_no_fallback(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-arole-none")

        agent = SimpleNamespace(role=None)
        event = make_event(agent=agent)
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.agent_role" not in attr_keys


class TestSetExtraAttributesAgentExecution:
    """Tests for agent execution fields in _set_extra_attributes."""

    def test_task_prompt(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tprompt")

        event = make_event(task_prompt="You are a researcher. Analyze...")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.task_prompt", "You are a researcher. Analyze..."
        )

    def test_task_prompt_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tprompt-long")

        large_prompt = "p" * 5000
        event = make_event(task_prompt=large_prompt)
        bridge._set_extra_attributes(span, event)

        prompt_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.task_prompt"
        ]
        assert len(prompt_calls) == 1
        assert len(prompt_calls[0][0][1]) == 5000

    def test_tools_list_with_name_attribute(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tools-list")

        tool1 = SimpleNamespace(name="search")
        tool2 = SimpleNamespace(name="calculator")
        event = make_event(tools=[tool1, tool2])
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.tools", "['search', 'calculator']"
        )

    def test_tools_list_without_name_attribute(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tools-noname")

        event = make_event(tools=["raw_tool_1", "raw_tool_2"])
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.tools", "['raw_tool_1', 'raw_tool_2']"
        )

    def test_tools_tuple_also_works(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tools-tuple")

        tool1 = SimpleNamespace(name="writer")
        event = make_event(tools=(tool1,))
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.tools", "['writer']")

    def test_tools_empty_list_not_set(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tools-empty")

        event = make_event(tools=[])
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.tools" not in attr_keys

    def test_tools_non_list_not_set(self):
        """tools as a string (not list/tuple) should not match the isinstance check."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tools-str")

        event = make_event(tools="not a list")
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.tools" not in attr_keys

    def test_tools_list_limited_to_20(self):
        """Only first 20 tools should be extracted."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tools-20")

        tools = [SimpleNamespace(name=f"tool_{i}") for i in range(30)]
        event = make_event(tools=tools)
        bridge._set_extra_attributes(span, event)

        tools_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.tools"
        ]
        assert len(tools_calls) == 1
        val = tools_calls[0][0][1]
        # Should contain tool_0 through tool_19 but not tool_20
        assert "tool_19" in val
        assert "tool_20" not in val


class TestSetExtraAttributesCrew:
    """Tests for crew field extraction in _set_extra_attributes."""

    def test_crew_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-crew")

        event = make_event(crew_name="Research Crew")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.crew_name", "Research Crew")

    def test_inputs(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-inputs")

        event = make_event(inputs={"topic": "AI"})
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.inputs", "{'topic': 'AI'}")

    def test_inputs_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-inputs-long")

        large_inputs = "i" * 5000
        event = make_event(inputs=large_inputs)
        bridge._set_extra_attributes(span, event)

        inp_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.inputs"
        ]
        assert len(inp_calls) == 1
        assert len(inp_calls[0][0][1]) == 5000

    def test_total_tokens(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tokens")

        event = make_event(total_tokens=1500)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.total_tokens", 1500)

    def test_total_tokens_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tokens0")

        event = make_event(total_tokens=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.total_tokens", 0)


class TestSetExtraAttributesContext:
    """Tests for context field in _set_extra_attributes."""

    def test_context_string(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ctx")

        event = make_event(context="previous task output")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.context", "previous task output"
        )

    def test_context_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ctx-long")

        large_ctx = "c" * 5000
        event = make_event(context=large_ctx)
        bridge._set_extra_attributes(span, event)

        ctx_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.context"
        ]
        assert len(ctx_calls) == 1
        assert len(ctx_calls[0][0][1]) == 5000

    def test_context_non_string_not_set(self):
        """context that is not a string should not be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ctx-notstr")

        event = make_event(context=["list", "context"])
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.context" not in attr_keys

    def test_context_empty_string_not_set(self):
        """Empty string is falsy, so context should not be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ctx-empty")

        event = make_event(context="")
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.context" not in attr_keys


class TestSetExtraAttributesFlow:
    """Tests for flow field extraction in _set_extra_attributes."""

    def test_flow_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-flow")

        event = make_event(flow_name="ResearchFlow")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.flow_name", "ResearchFlow")

    def test_method_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-method")

        event = make_event(method_name="execute_step")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.method_name", "execute_step")


class TestSetExtraAttributesOperation:
    """Tests for operation field extraction in _set_extra_attributes."""

    def test_operation_field(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-op")

        event = make_event(operation="similarity_search")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.operation", "similarity_search")


class TestSetExtraAttributesError:
    """Tests for error field extraction in _set_extra_attributes."""

    def test_error_field(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-err")

        event = make_event(error="Connection refused")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.error", "Connection refused")

    def test_error_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-err-long")

        large = "e" * 5000
        event = make_event(error=large)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.error"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 5000
