"""Span attributes for memory, tool, knowledge and MCP events."""

from src.services.otel_tracing.event_bridge import OTelEventBridge

from .support import make_event, make_tracer


class TestSetExtraAttributesMemoryType:
    """source_type is recorded; no memory_type is derived from it any more.

    The short_term / long_term / entity derivation belonged to the removed
    per-type memory split, and every memory event now reports
    ``unified_memory``, so no branch could ever have fired.
    """

    def test_unknown_source_type_no_memory_type(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mem-unk")

        event = make_event(source_type="SomethingElse")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.source_type", "SomethingElse")
        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.memory_type" not in attr_keys

    def test_no_source_type(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-no-st")

        event = make_event()
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.source_type" not in attr_keys
        assert "kasal.extra.memory_type" not in attr_keys


class TestSetExtraAttributesMemoryFields:
    """Tests for memory query/save field extraction in _set_extra_attributes."""

    def test_query_field(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-query")

        event = make_event(query="What is the capital?")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.query", "What is the capital?")

    def test_value_field(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-val")

        event = make_event(value="stored value content")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.value", "stored value content")

    def test_query_time_ms(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-qtime")

        event = make_event(query_time_ms=42.5)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.query_time_ms", 42.5)

    def test_query_time_ms_zero(self):
        """Zero is a valid query_time_ms value (not None)."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-qtime0")

        event = make_event(query_time_ms=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.query_time_ms", 0.0)

    def test_save_time_ms(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-stime")

        event = make_event(save_time_ms=15.3)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.save_time_ms", 15.3)

    def test_retrieval_time_ms(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-rtime")

        event = make_event(retrieval_time_ms=88.1)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.retrieval_time_ms", 88.1)

    def test_memory_content(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mcontent")

        event = make_event(memory_content="remembered fact")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.memory_content", "remembered fact"
        )

    def test_memory_content_not_truncated(self):
        """memory_content uses str() directly, no truncation."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-mcontent-long")

        large = "m" * 5000
        event = make_event(memory_content=large)
        bridge._set_extra_attributes(span, event)

        mc_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.memory_content"
        ]
        assert len(mc_calls) == 1
        assert len(mc_calls[0][0][1]) == 5000

    def test_limit_field(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-lim")

        event = make_event(limit=10)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.limit", 10)

    def test_limit_zero_is_set(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-lim0")

        event = make_event(limit=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.limit", 0)

    def test_score_threshold(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-score")

        event = make_event(score_threshold=0.75)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.score_threshold", 0.75)

    def test_score_threshold_zero_is_set(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-score0")

        event = make_event(score_threshold=0.0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.score_threshold", 0.0)

    def test_results_count_from_list(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-rcnt")

        event = make_event(results=["r1", "r2", "r3"])
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.results_count", 3)

    def test_results_count_empty_list(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-rcnt0")

        event = make_event(results=[])
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.results_count", 0)

    def test_results_count_from_tuple(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-rcnt-t")

        event = make_event(results=("a", "b"))
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.results_count", 2)

    def test_results_count_non_list_ignored(self):
        """Non-list/tuple results (e.g. a string) should not set results_count."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-rcnt-str")

        event = make_event(results="some string result")
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.results_count" not in attr_keys

    def test_results_count_none_ignored(self):
        """When results is not present, results_count should not be set."""
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-rcnt-none")

        event = make_event()
        bridge._set_extra_attributes(span, event)

        attr_keys = [c[0][0] for c in span.set_attribute.call_args_list]
        assert "kasal.extra.results_count" not in attr_keys


class TestSetExtraAttributesTool:
    """Tests for tool field extraction in _set_extra_attributes."""

    def test_tool_name_from_tool_name_attr(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tn")

        event = make_event(tool_name="search_api")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.tool_name", "search_api")

    def test_tool_name_from_tool_attr_fallback(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tn-fb")

        event = make_event(tool_name=None, tool="calc_tool")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.tool_name", "calc_tool")

    def test_tool_name_empty_falls_to_tool_attr(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tn-empty")

        event = make_event(tool_name="", tool="fallback")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.tool_name", "fallback")

    def test_tool_args(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-targs")

        event = make_event(tool_args={"query": "test"})
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.tool_args", "{'query': 'test'}")

    def test_tool_args_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-targs-long")

        large_args = "a" * 5000
        event = make_event(tool_args=large_args)
        bridge._set_extra_attributes(span, event)

        args_calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.tool_args"
        ]
        assert len(args_calls) == 1
        assert len(args_calls[0][0][1]) == 5000

    def test_tool_class_with_dunder_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tcls")

        class MyTool:
            pass

        event = make_event(tool_class=MyTool)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.tool_class", "MyTool")

    def test_tool_class_without_dunder_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-tcls-noname")

        event = make_event(tool_class="SomeToolClassString")
        bridge._set_extra_attributes(span, event)

        # getattr(tool_class, "__name__", str(tool_class)) -> str("SomeToolClassString")
        span.set_attribute.assert_any_call(
            "kasal.extra.tool_class", "SomeToolClassString"
        )

    def test_from_cache_true(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-cache-t")

        event = make_event(from_cache=True)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.from_cache", True)

    def test_from_cache_false(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-cache-f")

        event = make_event(from_cache=False)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.from_cache", False)

    def test_run_attempts(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-runs")

        event = make_event(run_attempts=3)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.run_attempts", 3)

    def test_run_attempts_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-runs0")

        event = make_event(run_attempts=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.run_attempts", 0)

    def test_delegations(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-deleg")

        event = make_event(delegations=2)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.delegations", 2)

    def test_delegations_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-deleg0")

        event = make_event(delegations=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.delegations", 0)


class TestSetExtraAttributesKnowledge:
    """Tests for knowledge field extraction in _set_extra_attributes."""

    def test_retrieved_knowledge(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-know")

        event = make_event(retrieved_knowledge="relevant facts")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.retrieved_knowledge", "relevant facts"
        )

    def test_retrieved_knowledge_not_truncated(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-know-long")

        large = "k" * 5000
        event = make_event(retrieved_knowledge=large)
        bridge._set_extra_attributes(span, event)

        calls = [
            c
            for c in span.set_attribute.call_args_list
            if c[0][0] == "kasal.extra.retrieved_knowledge"
        ]
        assert len(calls) == 1
        assert len(calls[0][0][1]) == 5000


class TestSetExtraAttributesMCP:
    """Tests for MCP field extraction in _set_extra_attributes."""

    def test_server_name(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-sname")

        event = make_event(server_name="mcp-tools")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.server_name", "mcp-tools")

    def test_server_url(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-surl")

        event = make_event(server_url="https://example.com/mcp")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call(
            "kasal.extra.server_url", "https://example.com/mcp"
        )

    def test_transport_type(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-trans")

        event = make_event(transport_type="sse")
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.transport_type", "sse")

    def test_connection_duration_ms(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-conndur")

        event = make_event(connection_duration_ms=150.5)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.connection_duration_ms", 150.5)

    def test_connection_duration_ms_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-conndur0")

        event = make_event(connection_duration_ms=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.connection_duration_ms", 0.0)

    def test_execution_duration_ms(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-execdur")

        event = make_event(execution_duration_ms=320.7)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.execution_duration_ms", 320.7)

    def test_execution_duration_ms_zero(self):
        tracer, span = make_tracer()
        bridge = OTelEventBridge(tracer, "job-execdur0")

        event = make_event(execution_duration_ms=0)
        bridge._set_extra_attributes(span, event)

        span.set_attribute.assert_any_call("kasal.extra.execution_duration_ms", 0.0)
