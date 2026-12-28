"""OTelEventBridge._emit_span: turning one engine event into one span."""

from types import SimpleNamespace
from unittest.mock import MagicMock

from src.services.otel_tracing.event_bridge import OTelEventBridge

from .support import make_event, make_tracer


class TestOTelEventBridgeEmitSpan:
    """Tests for OTelEventBridge._emit_span method."""

    def test_emit_span_with_all_fields(self):
        """Span gets all core attributes when event has agent, task, tool, output."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-all")

        event = make_event(
            agent_role="Researcher",
            task_name="Gather data",
            tool_name="web_search",
            output="Found results",
        )

        bridge._emit_span("kasal.task.execute", "task_started", event)

        # context=None -> fall back to the ambient context; see _dag_parent_context.
        tracer.start_as_current_span.assert_called_once_with(
            "kasal.task.execute", context=None
        )
        span.set_attribute.assert_any_call("kasal.event_type", "task_started")
        span.set_attribute.assert_any_call("kasal.agent_name", "Researcher")
        span.set_attribute.assert_any_call("kasal.task_name", "Gather data")
        span.set_attribute.assert_any_call("kasal.tool_name", "web_search")
        span.set_attribute.assert_any_call("kasal.output_content", "Found results")

    def test_task_started_carries_the_untruncated_description(self):
        """The one uncapped copy rides on the task's own span."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-full-desc")
        long_description = "d" * 900

        bridge._emit_span(
            "kasal.task.execute",
            "task_started",
            make_event(task=SimpleNamespace(description=long_description, name="t")),
        )

        span.set_attribute.assert_any_call("kasal.task_name", long_description[:500])
        span.set_attribute.assert_any_call(
            "kasal.extra.task_description_full", long_description
        )

    def test_other_events_do_not_repeat_the_full_description(self):
        """Every event of a task carries the capped copy — only one carries the
        whole thing, or the trace table pays for it on every row."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-full-desc-once")

        bridge._emit_span(
            "kasal.agent.execute",
            "agent_execution",
            make_event(task=SimpleNamespace(description="d" * 900, name="t")),
        )

        full_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c.args and c.args[0] == "kasal.extra.task_description_full"
        ]
        assert full_calls == []

    def test_llm_call_inside_a_memory_save_is_marked_as_labelling(self):
        """The memory layer's own LLM call runs between the save's started and
        completed events, after the task finished — mark it as bookkeeping."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mem-label")

        bridge._emit_span(
            "kasal.memory.save_started", "memory_write_started", make_event()
        )
        bridge._emit_span("kasal.llm.call_started", "llm_call", make_event(model="m"))

        span.set_attribute.assert_any_call(
            "kasal.extra.llm_purpose", "memory_labelling"
        )

    def test_llm_call_outside_a_memory_save_is_not_marked(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mem-label-off")

        bridge._emit_span(
            "kasal.memory.save_started", "memory_write_started", make_event()
        )
        bridge._emit_span("kasal.memory.save_completed", "memory_write", make_event())
        bridge._emit_span("kasal.llm.call_started", "llm_call", make_event(model="m"))

        purpose_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c.args and c.args[0] == "kasal.extra.llm_purpose"
        ]
        assert purpose_calls == []

    def test_memory_event_inherits_current_agent_task(self):
        """A memory event without its own agent/task is attributed to the most
        recent agent/task (RecallFlow runs without the agent/task ContextVar)."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mem-attr")

        # Agent/task event establishes the current agent/task.
        bridge._emit_span(
            "kasal.agent.execute",
            "agent_execution",
            make_event(agent_role="Researcher", task_name="Gather data"),
        )
        # Memory failure event carries no agent/task of its own.
        bridge._emit_span(
            "kasal.memory.query_failed",
            "memory_retrieval_failed",
            make_event(error="boom"),
        )

        span.set_attribute.assert_any_call("kasal.agent_name", "Researcher")
        span.set_attribute.assert_any_call("kasal.task_name", "Gather data")
        span.set_status.assert_called()  # failed event marked ERROR

    def test_non_memory_event_does_not_inherit_agent_fallback(self):
        """The fallback is scoped to memory events only."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-no-inherit")
        bridge._current_agent_name = "Researcher"

        bridge._emit_span("kasal.tool.execute", "tool_usage", make_event(tool_name="t"))

        agent_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c.args and c.args[0] == "kasal.agent_name"
        ]
        assert agent_calls == []

    def test_memory_span_stamped_with_current_task_id(self):
        """A memory event without its own task_id is stamped with the most-recent
        task_id so the frontend groups it under the task (not 'Unassigned')."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-taskid")

        # A task event carries the task_id → tracked on the bridge.
        bridge._emit_span(
            "kasal.task.execute",
            "task_started",
            make_event(agent_role="A", task_name="T", task_id="task-123"),
        )
        assert bridge._current_task_id == "task-123"

        # A later memory write (no task_id of its own) is stamped with it.
        span.set_attribute.reset_mock()
        bridge._emit_span("kasal.memory.save_completed", "memory_write", make_event())
        span.set_attribute.assert_any_call("kasal.extra.task_id", "task-123")

    def test_non_memory_event_not_stamped_with_fallback_task_id(self):
        """The task_id fallback stamp is scoped to memory events only."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-nostamp")
        bridge._current_task_id = "task-123"

        bridge._emit_span("kasal.llm.call_started", "llm_call", make_event())

        stamped = [
            c
            for c in span.set_attribute.call_args_list
            if c.args and c.args[0] == "kasal.extra.task_id"
        ]
        assert stamped == []

    def test_guardrail_llm_call_reattributed_to_owner_task(self):
        """A guardrail's own LLM call (agent='Guardrail Agent', no task) is
        re-attributed to the task being validated, so it nests under that task
        instead of a separate 'Guardrail Agent / Unassigned' lane."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-gr")

        # Running task establishes the owner agent/task/task_id.
        bridge._emit_span(
            "kasal.task.execute",
            "task_started",
            make_event(agent_role="Researcher", task_name="Gather", task_id="task-7"),
        )
        # Guardrail starts → captures the owner task.
        bridge._emit_span("kasal.guardrail.started", "guardrail_started", make_event())

        # The guardrail's own LLM call: carries the internal "Guardrail Agent"
        # and NO task of its own.
        span.set_attribute.reset_mock()
        bridge._emit_span(
            "kasal.llm.call", "llm_call", make_event(agent_role="Guardrail Agent")
        )

        span.set_attribute.assert_any_call("kasal.agent_name", "Researcher")
        span.set_attribute.assert_any_call("kasal.task_name", "Gather")
        span.set_attribute.assert_any_call("kasal.extra.task_id", "task-7")
        span.set_attribute.assert_any_call("kasal.extra.guardrail_validation", True)
        # The "Guardrail Agent" name must NOT leak into the running-agent tracker.
        assert bridge._current_agent_name == "Researcher"

    def test_guardrail_window_closes_on_completion(self):
        """After the guardrail completes, later task-less LLM calls are NOT
        re-attributed (the window is bounded by started→completed/failed)."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-gr2")
        bridge._emit_span(
            "kasal.task.execute",
            "task_started",
            make_event(agent_role="Researcher", task_name="Gather", task_id="task-7"),
        )
        bridge._emit_span("kasal.guardrail.started", "guardrail_started", make_event())
        bridge._emit_span("kasal.guardrail.completed", "llm_guardrail", make_event())

        span.set_attribute.reset_mock()
        bridge._emit_span(
            "kasal.llm.call", "llm_call", make_event(agent_role="Guardrail Agent")
        )

        marked = [
            c
            for c in span.set_attribute.call_args_list
            if c.args and c.args[0] == "kasal.extra.guardrail_validation"
        ]
        assert marked == []

    def test_memory_write_completion_attributed_to_starting_task(self):
        """A background save that finishes during a later task is attributed to
        the task that STARTED it, not the task active at completion time."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-savecorr")

        # Task 1 active; its agent kicks off a save.
        bridge._emit_span(
            "kasal.task.execute",
            "task_started",
            make_event(task_id="t1", task_name="T1", agent_role="A"),
        )
        bridge._emit_span(
            "kasal.memory.save_started", "memory_write_started", make_event()
        )

        # Task 2 starts → current task moves on while the save is still running.
        bridge._emit_span(
            "kasal.task.execute",
            "task_started",
            make_event(task_id="t2", task_name="T2", agent_role="A"),
        )

        # Task 1's save completes now — must be attributed back to t1.
        span.set_attribute.reset_mock()
        bridge._emit_span("kasal.memory.save_completed", "memory_write", make_event())
        span.set_attribute.assert_any_call("kasal.extra.task_id", "t1")

    def test_emit_span_with_no_fields(self):
        """Span gets only event_type when event has no extractable fields."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-empty")

        event = make_event()
        bridge._emit_span("kasal.task.execute", "task_started", event)

        span.set_attribute.assert_any_call("kasal.event_type", "task_started")
        # Verify optional attributes were NOT set
        attr_calls = [c[0] for c in span.set_attribute.call_args_list]
        [c[0] for c in attr_calls]
        assert ("kasal.agent_name",) not in attr_calls or all(
            c[0][0] != "kasal.agent_name"
            for c in span.set_attribute.call_args_list
            if len(c[0]) > 0
        )

    def test_emit_span_with_failed_event_type_sets_error_status(self):
        """Event types containing 'failed' should set span status to ERROR."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-fail")

        event = make_event(error="Something went wrong")
        bridge._emit_span("kasal.task.fail", "task_failed", event)

        from opentelemetry.trace import StatusCode

        span.set_status.assert_called_once_with(
            StatusCode.ERROR, "Something went wrong"
        )

    def test_emit_span_with_error_event_type_sets_error_status(self):
        """Event types containing 'error' should set span status to ERROR."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-err")

        event = make_event(error=None, message="Tool error occurred")
        bridge._emit_span("kasal.tool.error", "tool_error", event)

        from opentelemetry.trace import StatusCode

        span.set_status.assert_called_once_with(StatusCode.ERROR, "Tool error occurred")

    def test_emit_span_error_event_with_no_error_or_message(self):
        """Failed event with neither error nor message uses empty string."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-no-msg")

        event = make_event()
        bridge._emit_span("kasal.task.fail", "task_failed", event)

        from opentelemetry.trace import StatusCode

        span.set_status.assert_called_once_with(StatusCode.ERROR, "")

    def test_emit_span_exception_is_caught_and_logged(self):
        """An exception inside _emit_span is caught and logged, not raised."""
        tracer = MagicMock()
        tracer.start_as_current_span.side_effect = RuntimeError("tracer broke")
        bridge = OTelEventBridge(tracer, "job-exc")

        event = make_event()
        # Should not raise
        bridge._emit_span("span_name", "event_type", event)

    def test_emit_span_task_name_truncated_to_500(self):
        """task_name attribute on the span is truncated to 500 chars."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-trunc")

        long_task = "z" * 700
        event = make_event(task_name=long_task)
        bridge._emit_span("kasal.task.execute", "task_started", event)

        # _get_task_name applies _safe_str (500) and then span code does [:500]
        task_calls = [
            c for c in span.set_attribute.call_args_list if c[0][0] == "kasal.task_name"
        ]
        assert len(task_calls) == 1
        assert len(task_calls[0][0][1]) == 500

    def test_emit_span_non_error_event_does_not_set_error_status(self):
        """A normal event type should not call set_status."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ok-status")

        event = make_event()
        bridge._emit_span("kasal.task.execute", "task_started", event)

        span.set_status.assert_not_called()
