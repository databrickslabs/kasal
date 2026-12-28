"""OTelEventBridge construction, bus registration and handler dispatch."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.services.otel_tracing.event_bridge import (
    _EVENT_CLASSES,
    _EVENT_SPAN_MAP,
    OTelEventBridge,
)

from .support import make_event, make_tracer


class TestOTelEventBridgeInit:
    """Tests for OTelEventBridge initialization."""

    def test_initialization_stores_fields(self):
        tracer = MagicMock()
        bridge = OTelEventBridge(tracer, "job-123", group_context="grp")

        assert bridge._tracer is tracer
        assert bridge._job_id == "job-123"
        assert bridge._group_context == "grp"
        assert bridge._registered_count == 0

    def test_initialization_default_group_context(self):
        tracer = MagicMock()
        bridge = OTelEventBridge(tracer, "job-456")

        assert bridge._group_context is None

    def test_initialization_with_none_group_context(self):
        tracer = MagicMock()
        bridge = OTelEventBridge(tracer, "job-789", group_context=None)

        assert bridge._group_context is None


class TestOTelEventBridgeRegister:
    """Tests for OTelEventBridge.register method."""

    def test_register_successful_imports(self):
        """Every declared event class gets registered when it imports cleanly."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-reg")
        event_bus = MagicMock()

        # Built FROM _EVENT_CLASSES, not from a hand-maintained copy of it. The
        # copy that used to live here drifted: entries were added to the
        # production list and never here, so the fake module lacked them,
        # getattr raised AttributeError, and the count silently disagreed.
        #
        # getattr(module, class_name) must return a type whose __name__ is the
        # class name, so _register_handler can find it in _EVENT_SPAN_MAP.
        class_types = {name: type(name, (), {}) for _module, name in _EVENT_CLASSES}
        fake_module = SimpleNamespace(**class_types)

        with patch("importlib.import_module", return_value=fake_module):
            count = bridge.register(event_bus)

        assert count == len(_EVENT_CLASSES)
        assert bridge._registered_count == len(_EVENT_CLASSES)

    def test_every_declared_event_class_actually_resolves(self):
        """No entry in _EVENT_CLASSES names a class that does not exist.

        register() catches ImportError/AttributeError per entry and logs the name
        as "missing", so a dead entry costs nothing at runtime except a warning —
        which is the problem. Twelve dead crewAI-era names (Knowledge*,
        AgentReasoning*, MCP*, HumanFeedback*) meant that warning fired twelve
        times every run, so the one case it exists to catch — a real event type
        silently absent from every trace — was buried in the noise.
        """
        import importlib

        unresolvable = []
        for module_path, class_name in _EVENT_CLASSES:
            try:
                getattr(importlib.import_module(module_path), class_name)
            except (ImportError, AttributeError):
                unresolvable.append(f"{module_path}.{class_name}")

        assert not unresolvable, (
            "these event classes are subscribed to but do not exist:\n  "
            + "\n  ".join(unresolvable)
            + "\n\nEither implement/emit them, or drop them from _EVENT_CLASSES."
        )

    def test_register_handles_import_error(self):
        """ImportError for a module is caught and that class is skipped."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-imp-err")
        event_bus = MagicMock()

        with patch("importlib.import_module", side_effect=ImportError("no module")):
            count = bridge.register(event_bus)

        assert count == 0
        assert bridge._registered_count == 0

    def test_register_handles_attribute_error(self):
        """AttributeError for a missing class on the module is caught."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-attr-err")
        event_bus = MagicMock()

        # Return an empty SimpleNamespace: getattr(ns, "SomeClass") raises
        # AttributeError because the attribute does not exist.
        empty_module = SimpleNamespace()

        with patch("importlib.import_module", return_value=empty_module):
            count = bridge.register(event_bus)

        assert count == 0

    def test_register_mixed_success_and_failure(self):
        """Some imports succeed, some fail -- only successes count."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mixed")
        event_bus = MagicMock()

        # All class names from register() _EVENT_CLASSES list
        all_class_names = [
            "CrewKickoffStartedEvent",
            "CrewKickoffCompletedEvent",
            "AgentExecutionStartedEvent",
            "AgentExecutionCompletedEvent",
            "TaskStartedEvent",
            "TaskCompletedEvent",
            "TaskFailedEvent",
            "ToolUsageStartedEvent",
            "ToolUsageFinishedEvent",
            "ToolUsageErrorEvent",
            "LLMCallStartedEvent",
            "LLMCallCompletedEvent",
            "LLMCallFailedEvent",
            "LLMStreamChunkEvent",
            "MemorySaveStartedEvent",
            "MemorySaveCompletedEvent",
            "MemoryQueryStartedEvent",
            "MemoryQueryCompletedEvent",
            "MemoryRetrievalCompletedEvent",
            "KnowledgeRetrievalStartedEvent",
            "KnowledgeRetrievalCompletedEvent",
            "AgentReasoningStartedEvent",
            "AgentReasoningCompletedEvent",
            "AgentReasoningFailedEvent",
            "LLMGuardrailStartedEvent",
            "LLMGuardrailCompletedEvent",
            "LLMGuardrailFailedEvent",
            "FlowStartedEvent",
            "FlowFinishedEvent",
            "FlowCreatedEvent",
            "MCPConnectionStartedEvent",
            "MCPConnectionCompletedEvent",
            "MCPToolExecutionStartedEvent",
            "MCPToolExecutionCompletedEvent",
            "HumanFeedbackRequestedEvent",
            "HumanFeedbackReceivedEvent",
        ]
        class_types = {name: type(name, (), {}) for name in all_class_names}
        fake_module = SimpleNamespace(**class_types)

        call_count = 0

        def import_side_effect(module_path):
            nonlocal call_count
            call_count += 1
            if call_count % 2 == 0:
                raise ImportError("fail")
            return fake_module

        with patch("importlib.import_module", side_effect=import_side_effect):
            count = bridge.register(event_bus)

        # 34 total entries; every other import call fails.
        # However some modules are imported multiple times (e.g. crewai.events),
        # so the count depends on which calls succeed vs fail.
        # The important assertion: some succeed and some fail.
        assert 0 < count < 34


class TestOTelEventBridgeRegisterHandler:
    """Tests for OTelEventBridge._register_handler method."""

    def test_skip_event_in_skip_events_set(self):
        """LLMStreamChunkEvent is in _SKIP_EVENTS and should be skipped."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-skip")
        event_bus = MagicMock()

        skip_cls = type("LLMStreamChunkEvent", (), {})
        bridge._register_handler(event_bus, skip_cls)

        event_bus.on.assert_not_called()

    def test_no_mapping_for_unknown_event(self):
        """An event class not in _EVENT_SPAN_MAP is skipped with debug log."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-nomap")
        event_bus = MagicMock()

        unknown_cls = type("UnknownEventXYZ", (), {})
        bridge._register_handler(event_bus, unknown_cls)

        event_bus.on.assert_not_called()

    def test_successful_registration_calls_event_bus_on(self):
        """A known event class triggers event_bus.on(cls) decorator."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-ok")
        event_bus = MagicMock()

        known_cls = type("TaskStartedEvent", (), {})
        bridge._register_handler(event_bus, known_cls)

        event_bus.on.assert_called_once_with(known_cls)

    def test_handler_calls_emit_span(self):
        """The registered handler closure should call _emit_span with correct args."""
        tracer, _ = make_tracer()
        bridge = OTelEventBridge(tracer, "job-handler")
        bridge._emit_span = MagicMock()

        event_bus = MagicMock()
        # Make event_bus.on(cls) return the handler function (decorator pattern)
        handlers = {}

        def on_decorator(cls):
            def decorator(fn):
                handlers[cls] = fn
                return fn

            return decorator

        event_bus.on = on_decorator

        known_cls = type("TaskStartedEvent", (), {})
        bridge._register_handler(event_bus, known_cls)

        # Now call the registered handler
        fake_event = make_event()
        handlers[known_cls]("source", fake_event)

        bridge._emit_span.assert_called_once_with(
            "kasal.task.execute", "task_started", fake_event
        )


class TestIntegrationRegisterAndTrigger:
    """Integration-style tests that register a handler and then trigger it."""

    def test_full_flow_register_and_emit(self):
        """Register a handler via the decorator pattern and verify span emission."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-integ")

        handlers = {}

        class FakeEventBus:
            def on(self, cls):
                def decorator(fn):
                    handlers[cls.__name__] = fn
                    return fn

                return decorator

        event_bus = FakeEventBus()

        # Manually register a known event type
        task_started_cls = type("TaskStartedEvent", (), {})
        bridge._register_handler(event_bus, task_started_cls)

        assert "TaskStartedEvent" in handlers

        # Trigger the handler
        event = make_event(
            agent_role="Coder",
            task_name="Implement feature",
            output="Done",
        )
        handlers["TaskStartedEvent"]("source", event)

        # Verify span was created
        # context=None -> fall back to the ambient context; see _dag_parent_context.
        tracer.start_as_current_span.assert_called_once_with(
            "kasal.task.execute", context=None
        )
        span.set_attribute.assert_any_call("kasal.event_type", "task_started")
        span.set_attribute.assert_any_call("kasal.agent_name", "Coder")

    def test_full_flow_error_event_sets_status(self):
        """Register a failed event handler and verify error status is set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-integ-err")

        handlers = {}

        class FakeEventBus:
            def on(self, cls):
                def decorator(fn):
                    handlers[cls.__name__] = fn
                    return fn

                return decorator

        event_bus = FakeEventBus()

        task_failed_cls = type("TaskFailedEvent", (), {})
        bridge._register_handler(event_bus, task_failed_cls)

        event = make_event(error="Task timed out")
        handlers["TaskFailedEvent"]("source", event)

        from opentelemetry.trace import StatusCode

        span.set_status.assert_called_once_with(StatusCode.ERROR, "Task timed out")


class TestFailedMemoryEventMapping:
    """The failed memory events must be mapped so failures are visible
    (otherwise a failed save/recall silently disappears from the trace)."""

    def test_failed_memory_events_are_mapped(self):

        assert _EVENT_SPAN_MAP["MemorySaveFailedEvent"][1] == "memory_write_failed"
        assert _EVENT_SPAN_MAP["MemoryQueryFailedEvent"][1] == "memory_retrieval_failed"
        assert (
            _EVENT_SPAN_MAP["MemoryRetrievalFailedEvent"][1]
            == "memory_retrieval_failed"
        )

    def test_failed_memory_span_names(self):

        assert _EVENT_SPAN_MAP["MemorySaveFailedEvent"][0] == "kasal.memory.save_failed"
        assert (
            _EVENT_SPAN_MAP["MemoryQueryFailedEvent"][0] == "kasal.memory.query_failed"
        )
