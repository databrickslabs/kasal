"""DatabricksResponsesLLM responses: capturing output items, handling a response, response logging."""

import logging
from unittest.mock import MagicMock, PropertyMock

import pytest


class TestCaptureOutputItems:
    """Test _capture_output_items method."""

    def test_capture_with_model_dump(self, handler, make_response):
        """Should capture items using model_dump."""
        response = make_response(
            [
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [],
                    "phase": "commentary",
                },
            ]
        )
        handler._capture_output_items(response)
        assert len(handler._last_output_items) == 1
        assert handler._last_output_items[0].get("phase") == "commentary"

    def test_capture_empty_output(self, handler, make_response):
        """Should handle response with no output items."""
        response = make_response([])
        handler._capture_output_items(response)
        assert handler._last_output_items == []

    def test_capture_no_output_attribute(self, handler):
        """Should handle response without output attribute."""
        response = MagicMock(spec=[])  # No output attribute
        handler._capture_output_items(response)
        assert handler._last_output_items == []

    def test_capture_none_output(self, handler):
        """Should handle response with output=None."""
        response = MagicMock()
        response.output = None
        handler._capture_output_items(response)
        assert handler._last_output_items == []

    def test_capture_truncates_long_ids(self, handler, make_response):
        """IDs over 64 chars should be truncated."""
        long_id = "a" * 100
        response = make_response([{"type": "message", "id": long_id}])
        handler._capture_output_items(response)
        assert len(handler._last_output_items[0]["id"]) <= 64

    def test_capture_dict_item(self, handler):
        """Should handle items that are already dicts."""
        response = MagicMock()
        response.output = [{"type": "message", "phase": "final_answer"}]
        handler._capture_output_items(response)
        assert len(handler._last_output_items) == 1
        assert handler._last_output_items[0]["phase"] == "final_answer"

    def test_capture_item_with_to_dict(self, handler):
        """Should use to_dict if available and model_dump is not."""
        item = MagicMock(spec=["to_dict"])
        item.to_dict.return_value = {"type": "message", "phase": "commentary"}
        # Remove model_dump
        del item.model_dump

        response = MagicMock()
        response.output = [item]
        handler._capture_output_items(response)
        assert len(handler._last_output_items) == 1

    def test_capture_fallback_for_unknown_item(self, handler):
        """Items without model_dump, to_dict, or dict should use fallback."""

        class OpaqueItem:
            pass

        response = MagicMock()
        response.output = [OpaqueItem()]
        handler._capture_output_items(response)
        # Should not crash; may produce a fallback dict
        assert len(handler._last_output_items) == 1

    def test_capture_item_serialization_error(self, handler):
        """Items that fail serialization should be skipped gracefully."""
        item = MagicMock()
        item.model_dump.side_effect = Exception("serialize error")
        del item.to_dict  # Remove to_dict fallback

        # Also make dict() fail
        type(item).__iter__ = PropertyMock(side_effect=TypeError("not iterable"))

        response = MagicMock()
        response.output = [item]
        # Should not raise
        handler._capture_output_items(response)


class TestHandleResponses:
    """Test _run_responses method."""

    def test_text_response(self, handler, make_response):
        """Should return text content from response."""
        response = make_response(
            output_items=[
                {"type": "message", "role": "assistant", "phase": "final_answer"}
            ],
            output_text="Hello world!",
        )
        handler.client.responses.create.return_value = response

        params = {"model": "test", "input": []}
        result = handler._run_responses(params)
        assert result == "Hello world!"

    def test_function_call_response_without_available_functions(
        self, handler, make_response
    ):
        """Without available_functions the handler hands back the DECISION in the
        transport's flat {id, name, arguments} shape.

        This is the shape the sole consumer — _as_crewai_tool_calls in
        harnesses/crewai/llm.py — reads by top-level key. A nested
        {"function": {...}} here made it read name/arguments as absent, so every
        codex tool call became a nameless _ToolCall and the NEXT request 400'd
        on the empty function_call name. The `"function" not in ...` assertion is
        that regression, pinned.
        """
        response = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "fc-1",
                    "name": "search_tool",
                    "arguments": '{"query": "test"}',
                }
            ],
            output_text="",
        )
        handler.client.responses.create.return_value = response

        params = {"model": "test", "input": []}
        result = handler._run_responses(params)

        assert isinstance(result, list)
        assert len(result) == 1
        assert result[0]["name"] == "search_tool"
        assert result[0]["arguments"] == '{"query": "test"}'
        assert "function" not in result[0]

    def test_function_call_with_available_functions_loops_to_an_answer(
        self, handler, make_response
    ):
        """With available_functions the handler EXECUTES the tool, feeds the
        result back, and loops until the model answers — it is NOT single-shot.

        Round 1 returns a tool call; round 2 (after the output is appended)
        returns text. The old handler returned the tool's raw output after the
        first call, so an agent that opened with a plan/`todo` call never got a
        turn to do the real work. Both the call and its output must be resent
        (stateless endpoint)."""
        tool_call = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "fc-1",
                    "name": "my_tool",
                    "arguments": '{"key": "val"}',
                }
            ],
            output_text="",
        )
        final = make_response(output_items=[], output_text="Here is the answer.")
        handler.client.responses.create.side_effect = [tool_call, final]

        params = {"model": "test", "input": []}
        result = handler._run_responses(
            params,
            available_functions={"my_tool": lambda **kw: "executed"},
        )

        assert result == "Here is the answer."
        assert handler.client.responses.create.call_count == 2
        types = [it.get("type") for it in params["input"] if isinstance(it, dict)]
        assert "function_call" in types  # the call was resent...
        assert "function_call_output" in types  # ...alongside its output

    def test_function_call_with_bad_json_arguments(self, handler, make_response):
        """Invalid JSON arguments should degrade to an empty dict, not crash."""
        tool_call = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "fc-1",
                    "name": "my_tool",
                    "arguments": "not valid json",
                }
            ],
            output_text="",
        )
        final = make_response(output_items=[], output_text="done")
        handler.client.responses.create.side_effect = [tool_call, final]

        params = {"model": "test", "input": []}
        # Should not crash
        result = handler._run_responses(
            params,
            available_functions={"my_tool": lambda: "ok"},
        )
        assert result == "done"

    def test_plan_then_search_then_answer_runs_the_search(self, handler, make_response):
        """The exact reported bug, pinned.

        The agent opens with a `todo` (plan) call, then on its NEXT turn calls
        the MCP search, then answers. The single-shot handler executed only the
        `todo` and returned its output, so the search never ran and the task
        finished with a 0/N plan. Now every turn gets its round."""
        plan = make_response(
            output_items=[
                {"type": "function_call", "id": "c1", "name": "todo", "arguments": "{}"}
            ]
        )
        search = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "c2",
                    "name": "websearch_web_news",
                    "arguments": '{"query": "tech news"}',
                }
            ]
        )
        final = make_response(output_items=[], output_text="Curated news list.")
        handler.client.responses.create.side_effect = [plan, search, final]

        params = {"model": "test", "input": []}
        result = handler._run_responses(
            params,
            available_functions={
                "todo": lambda **kw: "planned",
                "websearch_web_news": lambda **kw: "results",
            },
        )

        assert result == "Curated news list."
        assert handler.client.responses.create.call_count == 3
        # Both tools' calls reached the request input across the two rounds.
        names = [
            it.get("name")
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call"
        ]
        assert names == ["todo", "websearch_web_news"]

    def test_all_parallel_calls_in_one_response_execute(self, handler, make_response):
        """Two calls in ONE response both run — not just the first.

        The single-shot handler returned after ``function_calls[0]``, so a
        parallel second call was silently dropped."""
        parallel = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "c1",
                    "name": "todo",
                    "arguments": "{}",
                },
                {
                    "type": "function_call",
                    "id": "c2",
                    "name": "websearch_web_news",
                    "arguments": "{}",
                },
            ]
        )
        final = make_response(output_items=[], output_text="answer")
        handler.client.responses.create.side_effect = [parallel, final]

        params = {"model": "test", "input": []}
        result = handler._run_responses(
            params,
            available_functions={
                "todo": lambda **kw: "a",
                "websearch_web_news": lambda **kw: "b",
            },
        )

        assert result == "answer"
        outputs = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call_output"
        ]
        assert [o["call_id"] for o in outputs] == ["c1", "c2"]

    def test_result_as_answer_tool_short_circuits(self, handler, make_response):
        """A tool flagged result_as_answer ends the loop with its own output."""

        def answer_tool(**kw):
            return "unused — fake base returns result_answer_tool"

        answer_tool.result_as_answer = True

        resp = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "c1",
                    "name": "answer_tool",
                    "arguments": "{}",
                }
            ]
        )
        handler.client.responses.create.return_value = resp

        params = {"model": "test", "input": []}
        result = handler._run_responses(
            params, available_functions={"answer_tool": answer_tool}
        )

        assert result == "result_answer_tool"
        # No second round — the tool's output was the answer.
        assert handler.client.responses.create.call_count == 1

    def test_tool_loop_is_round_bounded(self, handler, make_response):
        """A model that never stops calling tools cannot loop forever.

        With the fake base's fallback budget of 10 rounds, the loop runs 10
        tool rounds then makes ONE tool-less wrap-up call — 11 requests, then
        stops."""
        forever = make_response(
            output_items=[
                {"type": "function_call", "id": "c1", "name": "t", "arguments": "{}"}
            ]
        )
        handler.client.responses.create.return_value = forever

        params = {"model": "test", "input": []}
        result = handler._run_responses(
            params, available_functions={"t": lambda **kw: "again"}
        )

        assert result == ""  # wrap-up call has no output_text
        assert handler.client.responses.create.call_count == 11

    def test_api_error_raises(self, handler):
        """API errors should be re-raised after logging."""
        handler.client.responses.create.side_effect = RuntimeError("API down")

        params = {"model": "test", "input": []}
        with pytest.raises(RuntimeError, match="API down"):
            handler._run_responses(params)

    def test_empty_output_text(self, handler, make_response):
        """Response with empty output_text should return empty string."""
        response = make_response(output_items=[], output_text="")
        handler.client.responses.create.return_value = response

        params = {"model": "test", "input": []}
        result = handler._run_responses(params)
        assert result == ""

    def test_structured_output_with_response_model(self, handler, make_response):
        """Should attempt structured output validation when response_model is given."""
        response = make_response(output_items=[], output_text='{"result": "ok"}')
        handler.client.responses.create.return_value = response

        params = {"model": "test", "input": []}
        result = handler._run_responses(params, response_model=MagicMock())
        # _validate_structured_output returns content as-is in our mock
        assert result is not None

    def test_structured_output_validation_failure_falls_through(
        self, handler, make_response
    ):
        """Failed structured output validation should fall through to text."""
        response = make_response(output_items=[], output_text="plain text")
        handler.client.responses.create.return_value = response

        # Make validation raise ValueError
        handler._validate_structured_output = MagicMock(side_effect=ValueError("bad"))

        params = {"model": "test", "input": []}
        result = handler._run_responses(params, response_model=MagicMock())
        assert result == "plain text"

    def test_parse_tool_outputs_mode(self, handler, make_response):
        """When parse_tool_outputs is enabled, should return parsed result."""
        handler.parse_tool_outputs = True
        response = make_response(output_items=[], output_text="parsed output")
        handler.client.responses.create.return_value = response

        handler._extract_builtin_tool_outputs = MagicMock(
            return_value=[
                {"id": "ws1", "status": "completed", "type": "web_search_call"}
            ]
        )

        params = {"model": "test", "input": []}
        result = handler._run_responses(params)
        # It used to set .text on the list of tool outputs: AttributeError.
        assert result.text == "parsed output"
        assert result.builtin_tool_outputs[0]["type"] == "web_search_call"


class TestLogResponse:
    """Test _log_response method."""

    def test_logs_text_response(self, handler, make_response, caplog):
        """Should log response with text content."""
        response = make_response(
            output_items=[{"type": "message", "phase": "final_answer"}],
            output_text="Short answer",
        )
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_response(response)

    def test_logs_function_call_response(self, handler, make_response, caplog):
        """Should log response with function calls."""
        response = make_response(
            output_items=[
                {"type": "function_call", "name": "search", "arguments": "{}"}
            ],
            output_text="",
        )
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_response(response)

    def test_logs_empty_response(self, handler, make_response, caplog):
        """Should handle empty response gracefully."""
        response = make_response(output_items=[], output_text="")
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_response(response)

    def test_logs_long_text_response(self, handler, make_response, caplog):
        """Text over 500 chars should not be logged."""
        long_text = "x" * 600
        response = make_response(output_items=[], output_text=long_text)
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_response(response)

    def test_logs_response_without_output(self, handler, caplog):
        """Response without output attribute should not crash."""
        response = MagicMock(spec=["status"])
        response.status = "completed"
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_response(response)
