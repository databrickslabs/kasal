"""DatabricksResponsesLLM across turns: streaming, phase preservation, parallel calls, edge cases."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from .support import fake_event_bus


class TestStreamingResponses:
    def test_streams_answer_deltas_and_returns_completed_response(
        self, handler, make_response
    ):
        completed = make_response(output_text="Hello")
        stream = MagicMock()
        stream.__iter__.return_value = iter(
            [
                SimpleNamespace(
                    type="response.reasoning_summary_text.delta",
                    delta="private reasoning",
                ),
                SimpleNamespace(type="response.output_text.delta", delta="Hel"),
                SimpleNamespace(type="response.output_text.delta", delta="lo"),
                SimpleNamespace(type="response.completed", response=completed),
            ]
        )
        handler.stream = True
        handler.client.responses.create.return_value = stream
        agent, task = object(), object()
        fake_event_bus.emit.reset_mock()

        with patch.object(handler, "_cached_responses_create") as cached_create:
            result = handler._run_responses(
                {"model": "test", "input": []},
                from_task=task,
                from_agent=agent,
            )

        assert result == "Hello"
        handler.client.responses.create.assert_called_once_with(
            model="test", input=[], stream=True
        )
        cached_create.assert_not_called()
        chunks = [call.args[1] for call in fake_event_bus.emit.call_args_list]
        assert [chunk.chunk for chunk in chunks] == ["Hel", "lo"]
        assert [chunk.chunk_index for chunk in chunks] == [0, 1]
        assert all(
            chunk.from_task is task and chunk.from_agent is agent for chunk in chunks
        )
        stream.close.assert_called_once_with()

    def test_non_streaming_keeps_cached_request_path(self, handler):
        completed = object()
        handler.stream = False
        with patch.object(
            handler, "_cached_responses_create", return_value=completed
        ) as cached_create:
            result = handler._responses_create(
                {"model": "test", "input": []}, object(), object()
            )

        assert result is completed
        cached_create.assert_called_once_with({"model": "test", "input": []})
        handler.client.responses.create.assert_not_called()

    def test_missing_terminal_response_fails_instead_of_returning_partial_text(
        self, handler
    ):
        stream = MagicMock(spec=["__iter__", "close"])
        stream.__iter__.return_value = iter(
            [SimpleNamespace(type="response.output_text.delta", delta="partial")]
        )
        handler.stream = True
        handler.client.responses.create.return_value = stream

        with pytest.raises(RuntimeError, match="without a terminal response"):
            handler._responses_create({"model": "test", "input": []})

        stream.close.assert_called_once_with()


class TestMultiTurnPhasePreservation:
    """Integration-style tests verifying phase is preserved across turns."""

    def test_output_items_captured_with_phase(self, handler, make_response):
        """Output items with phase should be captured for next turn."""
        response = make_response(
            [
                {
                    "type": "message",
                    "role": "assistant",
                    "phase": "commentary",
                    "content": [{"type": "text", "text": "thinking..."}],
                },
                {
                    "type": "message",
                    "role": "assistant",
                    "phase": "final_answer",
                    "content": [{"type": "text", "text": "done"}],
                },
            ],
            output_text="done",
        )

        handler._capture_output_items(response)

        assert len(handler._last_output_items) == 2
        phases = [
            it.get("phase") for it in handler._last_output_items if it.get("phase")
        ]
        assert "commentary" in phases
        assert "final_answer" in phases

    def test_tool_choice_stays_unset_across_turns(self, handler, make_response):
        """Phase preservation is per-conversation state; tool policy is not.

        The handler used to carry a tool-call counter across turns and change
        tool_choice as it climbed. Nothing about turn N should now change what
        turn N+1 sends.
        """
        messages = [{"role": "user", "content": "test"}]
        tools = [{"name": "tool1"}]
        response = make_response(
            [
                {
                    "type": "function_call",
                    "id": "fc-1",
                    "name": "search",
                    "arguments": "{}",
                }
            ],
            output_text="",
        )
        handler.client.responses.create.return_value = response
        handler._run_responses({"model": "test", "input": []})

        first = handler._prepare_responses_params(messages, tools=tools)
        handler._run_responses({"model": "test", "input": []})
        second = handler._prepare_responses_params(messages, tools=tools)

        assert "tool_choice" not in first
        assert "tool_choice" not in second


class TestEdgeCases:
    """Test edge cases and error boundaries."""

    def test_empty_messages(self, handler):
        """Should handle empty messages list."""
        params = handler._prepare_responses_params([])
        assert params["input"] == []

    def test_mixed_message_types(self, handler):
        """Should handle a mix of normal, tool, and assistant messages."""
        messages = [
            {"role": "system", "content": "You are helpful"},
            {"role": "user", "content": "Hello"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {"id": "tc-1", "function": {"name": "get_data", "arguments": "{}"}}
                ],
            },
            {"role": "tool", "tool_call_id": "tc-1", "content": "data result"},
            {"role": "user", "content": "Thanks"},
        ]
        params = handler._prepare_responses_params(messages)
        # Should have converted tool and assistant tool_calls
        types_in_input = [
            it.get("type")
            for it in params["input"]
            if isinstance(it, dict) and "type" in it
        ]
        assert "function_call" in types_in_input
        assert "function_call_output" in types_in_input

    def test_multiple_tool_calls_in_single_assistant_message(self, handler):
        """Assistant message with multiple tool_calls should produce multiple function_call items."""
        messages = [
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {"id": "tc-1", "function": {"name": "tool_a", "arguments": "{}"}},
                    {
                        "id": "tc-2",
                        "function": {"name": "tool_b", "arguments": '{"x":1}'},
                    },
                ],
            },
        ]
        params = handler._prepare_responses_params(messages)
        fc_items = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call"
        ]
        assert len(fc_items) == 2
        assert fc_items[0]["name"] == "tool_a"
        assert fc_items[1]["name"] == "tool_b"

    def test_blank_name_tool_call_and_its_output_are_dropped(self, handler):
        """A tool_call with a blank function name cannot be sent.

        The Responses API requires input[].name (min length 1) on a
        function_call, so a blank one is a 400. The sanitiser drops it — AND its
        matching function_call_output, since an output with no matching call is
        just a different 400 ("No tool call found for call_id …"). A well-named
        sibling and its output must survive untouched.
        """
        messages = [
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {"id": "tc-blank", "function": {"name": "", "arguments": "{}"}},
                    {"id": "tc-ok", "function": {"name": "tool_ok", "arguments": "{}"}},
                ],
            },
            {"role": "tool", "tool_call_id": "tc-blank", "content": "orphan"},
            {"role": "tool", "tool_call_id": "tc-ok", "content": "kept"},
        ]
        params = handler._prepare_responses_params(messages)

        calls = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call"
        ]
        outputs = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call_output"
        ]
        # Only the well-named call and its output remain.
        assert [c["name"] for c in calls] == ["tool_ok"]
        assert [o["call_id"] for o in outputs] == ["tc-ok"]
        # Nothing blank-named reaches the request at all.
        assert all(c["name"] for c in calls)


class TestParallelFunctionCalls:
    """Several function calls in one response.

    What remains of the old ``TestMinRequiredToolCalls``. That class tested a
    forced-tool floor derived from the tool count —
    ``max(2, min(10, tool_count // 4 + 1))`` — which is gone; the tool count no
    longer influences anything the handler sends. Its one assertion about real
    behaviour was that a response carrying several function calls yields all of
    them, so that is what survives.
    """

    def test_every_call_in_one_response_is_returned(self, handler, make_response):
        response = make_response(
            output_items=[
                {
                    "type": "function_call",
                    "id": "fc-1",
                    "name": "tool_a",
                    "arguments": "{}",
                },
                {
                    "type": "function_call",
                    "id": "fc-2",
                    "name": "tool_b",
                    "arguments": "{}",
                },
            ],
            output_text="",
        )
        handler.client.responses.create.return_value = response

        result = handler._run_responses({"model": "test", "input": []})

        # Flat {id, name, arguments} shape (see
        # test_function_call_response_without_available_functions).
        assert [call["name"] for call in result] == ["tool_a", "tool_b"]
