"""Tool-round result alignment: the zip(calls, results) invariant.

``run_chat_round`` and ``run_responses_round`` pair each call with its result
using ``zip(..., strict=True)``. That is safe only because ``_run_calls`` appends
exactly one result per call on every branch, including the skipped and
superseded ones. These tests pin that invariant, so a future branch that drops a
result fails here rather than as a ValueError inside a live run.
"""

from src.core.llm.transport.tool_rounds import (
    SKIPPED_RESULT,
    run_chat_round,
    run_responses_round,
)


def _calls(n: int) -> list[dict]:
    return [
        {"id": f"call_{i}", "name": "search", "arguments": {"q": i}} for i in range(n)
    ]


def _execute(name, arguments):
    return f"result for {arguments['q']}"


def test_chat_round_pairs_every_call_with_a_result():
    conversation: list[dict] = []
    calls = _calls(3)

    outcome = run_chat_round(conversation, None, calls, _execute)

    assert len(outcome.results) == 3
    tool_messages = [m for m in conversation if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_messages] == ["call_0", "call_1", "call_2"]


def test_chat_round_past_deadline_still_answers_every_call():
    conversation: list[dict] = []
    calls = _calls(3)

    # A deadline already in the past: every call is skipped but still answered.
    outcome = run_chat_round(conversation, None, calls, _execute, deadline=0.0)

    assert outcome.exhausted is True
    assert outcome.results == [SKIPPED_RESULT] * 3
    tool_messages = [m for m in conversation if m["role"] == "tool"]
    assert len(tool_messages) == 3


def test_responses_round_pairs_every_call_with_a_result():
    conversation: list[dict] = []
    calls = _calls(2)

    outcome = run_responses_round(conversation, calls, _execute)

    assert len(outcome.results) == 2
    outputs = [m for m in conversation if m.get("type") == "function_call_output"]
    assert [m["call_id"] for m in outputs] == ["call_0", "call_1"]
