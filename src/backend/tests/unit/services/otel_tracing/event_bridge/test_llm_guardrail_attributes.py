"""Span attributes for reasoning, guardrail, HITL and LLM-call events."""

from types import SimpleNamespace

from src.services.otel_tracing.event_bridge import OTelEventBridge

from .support import make_event, make_tracer


class TestSetExtraAttributesReasoning:
    """Tests for reasoning field extraction in _set_extra_attributes."""

    def test_plan(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-plan")

        event = make_event(plan="Step 1: research. Step 2: analyze.")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.plan", "Step 1: research. Step 2: analyze."
        )

    def test_plan_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-plan-long")

        large = "p" * 5000
        event = make_event(plan=large)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.plan"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 5000

    def test_ready_true(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ready-t")

        event = make_event(ready=True)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.ready", True)

    def test_ready_false(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ready-f")

        event = make_event(ready=False)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.ready", False)

    def test_attempt(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-attempt")

        event = make_event(attempt=2)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.attempt", 2)

    def test_attempt_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-attempt0")

        event = make_event(attempt=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.attempt", 0)


class TestSetExtraAttributesGuardrail:
    """Tests for guardrail field extraction in _set_extra_attributes."""

    def test_guardrail(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-guard")

        event = make_event(guardrail="content_filter_v2")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.guardrail", "content_filter_v2")

    def test_guardrail_truncated_via_safe_str(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-guard-long")

        long = "g" * 600
        event = make_event(guardrail=long)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.guardrail"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 500

    def test_success_true(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-succ-t")

        event = make_event(success=True)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.success", True)

    def test_success_false(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-succ-f")

        event = make_event(success=False)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.success", False)

    def test_result_field(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-res")

        event = make_event(result="guardrail passed")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.result", "guardrail passed")

    def test_result_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-res-long")

        large = "r" * 5000
        event = make_event(result=large)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.result"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 5000

    def test_result_with_zero_value(self):
        """Zero is not None, so result should be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-res0")

        event = make_event(result=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.result", "0")

    def test_retry_count(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-retry")

        event = make_event(retry_count=3)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.retry_count", 3)

    def test_retry_count_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-retry0")

        event = make_event(retry_count=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.retry_count", 0)


class TestSetExtraAttributesHITL:
    """Tests for HITL field extraction in _set_extra_attributes."""

    def test_message_string(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msg")

        event = make_event(message="Please approve")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.message", "Please approve")

    def test_message_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msg-long")

        large_msg = "m" * 5000
        event = make_event(message=large_msg)
        bridge._set_extra_attributes(span, event)

        msg_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.message"
        ]
        assert len(msg_calls) == 1
        assert len(msg_calls[0][0][1]) == 5000

    def test_message_non_string_not_set(self):
        """message that is not a string (isinstance check) should not be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msg-notstr")

        event = make_event(message=42)
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.message" not in attr_keys

    def test_message_empty_string_not_set(self):
        """Empty string is falsy, so message should not be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msg-empty")

        event = make_event(message="")
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.message" not in attr_keys

    def test_feedback(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-fb")

        event = make_event(feedback="Approved with changes")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.feedback", "Approved with changes"
        )

    def test_feedback_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-fb-long")

        large = "f" * 5000
        event = make_event(feedback=large)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.feedback"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 5000

    def test_outcome(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-out")

        event = make_event(outcome="approved")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.outcome", "approved")


class TestSetExtraAttributesLLMCall:
    """Tests for LLM call field extraction in _set_extra_attributes."""

    def test_model(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-model")

        event = make_event(model="gpt-4")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.model", "gpt-4")

    def test_messages_as_list_with_user_messages(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msgs-user")

        messages = [
            {"role": "system", "content": "You are helpful"},
            {"role": "user", "content": "Hello there"},
            {"role": "assistant", "content": "Hi!"},
            {"role": "user", "content": "Final question"},
        ]
        event = make_event(messages=messages)
        bridge._set_extra_attributes(span, event)

        # Last user message extracted as prompt
        span.set_attribute.assert_any_call("kasal.extra.prompt", "Final question")
        span.set_attribute.assert_any_call("kasal.extra.message_count", 4)

    def test_messages_as_list_without_user_messages(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msgs-nouser")

        messages = [
            {"role": "system", "content": "You are helpful"},
            {"role": "assistant", "content": "Hi!"},
        ]
        event = make_event(messages=messages)
        bridge._set_extra_attributes(span, event)

        # No user messages -> no prompt attribute
        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.prompt" not in attr_keys
        span.set_attribute.assert_any_call("kasal.extra.message_count", 2)

    def test_messages_as_list_with_non_dict_entries(self):
        """Non-dict entries in messages list are skipped during user message extraction."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msgs-mixed")

        messages = ["raw string", {"role": "user", "content": "query"}]
        event = make_event(messages=messages)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.prompt", "query")
        span.set_attribute.assert_any_call("kasal.extra.message_count", 2)

    def test_messages_as_string(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msgs-str")

        event = make_event(messages="raw prompt string")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.prompt", "raw prompt string")

    def test_messages_as_string_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msgs-str-long")

        large = "s" * 5000
        event = make_event(messages=large)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.prompt"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 5000

    def test_messages_user_message_without_content_key(self):
        """User message dict missing 'content' key should use empty string."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-msgs-nocontent")

        messages = [{"role": "user"}]
        event = make_event(messages=messages)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.prompt", "")

    def test_call_type(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ctype")

        event = make_event(call_type="completion")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.call_type", "completion")

    def test_call_type_none_not_set(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ctype-none")

        event = make_event()
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.call_type" not in attr_keys

    def test_available_functions_dict(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-avail")

        event = make_event(
            available_functions={"search": {}, "calculate": {}, "write": {}}
        )
        bridge._set_extra_attributes(span, event)

        # Keys are extracted and passed through _safe_str
        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.available_tools"
        ]
        assert len(calls) == 1
        val = calls[0][0][1]
        assert "search" in val
        assert "calculate" in val
        assert "write" in val

    def test_available_functions_non_dict_not_set(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-avail-notdict")

        event = make_event(available_functions=["not", "a", "dict"])
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.available_tools" not in attr_keys

    def test_available_functions_empty_dict_not_set(self):
        """Empty dict is falsy, so available_tools should not be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-avail-empty")

        event = make_event(available_functions={})
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.available_tools" not in attr_keys


class TestSetExtraAttributesComprehensive:
    """Tests for _set_extra_attributes with many fields set at once."""

    def test_all_fields_set_simultaneously(self):
        """Verify all attribute branches work when a maximally-populated event is used."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-all-fields")

        # Create a type with __name__ == "WebSearchTool" using dynamic type creation
        ToolCls = type("WebSearchTool", (), {})

        task_obj = SimpleNamespace(
            id="task-id-from-obj",
            description="task desc from obj",
            name="task name from obj",
            _kasal_task_id="frontend-task-id",
        )

        event = make_event(
            task_id="tid-direct",
            task_name="tname-direct",
            task=task_obj,
            agent_role="Researcher",
            agent_id="agent-uuid",
            source_type="ShortTermMemory",
            query="search query",
            value="stored value",
            query_time_ms=10.5,
            save_time_ms=5.2,
            retrieval_time_ms=8.3,
            memory_content="content",
            limit=100,
            score_threshold=0.8,
            tool_name="search",
            tool_args='{"q": "test"}',
            tool_class=ToolCls,
            from_cache=True,
            run_attempts=2,
            delegations=1,
            crew_name="MyCrew",
            inputs={"topic": "AI"},
            total_tokens=1500,
            task_prompt="Analyze...",
            tools=[SimpleNamespace(name="tool1")],
            context="prev output",
            retrieved_knowledge="facts",
            plan="step 1, step 2",
            ready=True,
            attempt=3,
            guardrail="content_filter",
            success=True,
            result="passed",
            retry_count=0,
            flow_name="MainFlow",
            method_name="run_step",
            server_name="mcp-server",
            server_url="https://example.com",
            transport_type="sse",
            connection_duration_ms=50.0,
            execution_duration_ms=200.0,
            message="Please review",
            feedback="Looks good",
            outcome="approved",
            model="gpt-4",
            messages=[{"role": "user", "content": "Hello"}],
            call_type="chat",
            available_functions={"search": {}, "calc": {}},
            error="minor warning",
            operation="upsert",
        )

        bridge._set_extra_attributes(span, event)

        # Verify a representative sample of attributes were set
        expected_calls = [
            ("kasal.extra.task_id", "tid-direct"),
            ("kasal.extra.task_name", "tname-direct"),
            ("kasal.extra.frontend_task_id", "frontend-task-id"),
            ("kasal.extra.agent_role", "Researcher"),
            ("kasal.extra.agent_id", "agent-uuid"),
            ("kasal.extra.source_type", "ShortTermMemory"),
            ("kasal.extra.query_time_ms", 10.5),
            ("kasal.extra.save_time_ms", 5.2),
            ("kasal.extra.retrieval_time_ms", 8.3),
            ("kasal.extra.limit", 100),
            ("kasal.extra.score_threshold", 0.8),
            ("kasal.extra.tool_class", "WebSearchTool"),
            ("kasal.extra.from_cache", True),
            ("kasal.extra.run_attempts", 2),
            ("kasal.extra.delegations", 1),
            ("kasal.extra.crew_name", "MyCrew"),
            ("kasal.extra.total_tokens", 1500),
            ("kasal.extra.ready", True),
            ("kasal.extra.attempt", 3),
            ("kasal.extra.success", True),
            ("kasal.extra.retry_count", 0),
            ("kasal.extra.flow_name", "MainFlow"),
            ("kasal.extra.method_name", "run_step"),
            ("kasal.extra.server_name", "mcp-server"),
            ("kasal.extra.transport_type", "sse"),
            ("kasal.extra.connection_duration_ms", 50.0),
            ("kasal.extra.execution_duration_ms", 200.0),
            ("kasal.extra.message", "Please review"),
            ("kasal.extra.outcome", "approved"),
            ("kasal.extra.model", "gpt-4"),
            ("kasal.extra.prompt", "Hello"),
            ("kasal.extra.message_count", 1),
            ("kasal.extra.call_type", "chat"),
            ("kasal.extra.operation", "upsert"),
        ]

        for attr_key, attr_val in expected_calls:
            span.set_attribute.assert_any_call(attr_key, attr_val)

    def test_empty_event_sets_no_extra_attributes(self):
        """An event with no relevant fields should not set any extra attributes."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-empty-extra")

        event = make_event()
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_not_called()
