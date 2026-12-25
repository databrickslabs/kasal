"""Request shaping and error classification for DatabricksRetryLLM.

``call`` and ``acall`` shape a request through one step, ``_prepare_request``.
``acall`` used to skip the Gemini system-prompt merge that ``call`` applied, so
an async request (CrewAI's context-window summarization, among others) with more
than one system prompt reached a Gemini endpoint that accepts only one.
"""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from src.core.llm.transport import LLM, LLMContextLengthExceededError
from src.services.llm.handlers.databricks_errors import (
    CONTEXT_LENGTH_HINT,
    context_length_hint,
    is_auth_error,
    is_rate_limit_error,
    is_retryable_error,
)
from src.services.llm.handlers.databricks_fallback import NO_FALLBACK
from src.services.llm.handlers.databricks_payload import (
    sanitize_messages_for_databricks,
)
from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM


def _llm(model: str) -> DatabricksRetryLLM:
    with patch("src.services.llm.handlers.databricks_retry_llm.litellm"):
        llm = DatabricksRetryLLM(model=model, api_key="k")
    llm._get_backoff_time = lambda *a, **k: 0  # no real waits
    return llm


def _two_system_prompts() -> list:
    return [
        {"role": "system", "content": "You are an analyst."},
        {"role": "system", "content": "Answer in French."},
        {"role": "user", "content": "Summarize."},
    ]


class TestBothPathsShapeTheRequestTheSameWay:
    def test_acall_merges_gemini_system_prompts(self):
        llm = _llm("databricks/databricks-gemini-2-5-flash")
        sent = AsyncMock(return_value="ok")
        with (
            patch.object(LLM, "acall", sent),
            patch(
                "src.services.llm.handlers.databricks_retry_llm.renew_for_call",
                AsyncMock(),
            ),
        ):
            assert asyncio.run(llm.acall(_two_system_prompts())) == "ok"

        messages = sent.call_args.args[0]
        system = [m for m in messages if m["role"] == "system"]
        assert len(system) == 1
        assert system[0]["content"] == "You are an analyst.\n\nAnswer in French."

    def test_call_merges_gemini_system_prompts(self):
        llm = _llm("databricks/databricks-gemini-2-5-flash")
        with (
            patch.object(LLM, "call", return_value="ok") as sent,
            patch("time.sleep"),
        ):
            assert llm.call(_two_system_prompts()) == "ok"

        messages = sent.call_args.args[0]
        assert [m["role"] for m in messages] == ["system", "user"]

    def test_other_models_keep_their_system_prompts(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        sent = AsyncMock(return_value="ok")
        with (
            patch.object(LLM, "acall", sent),
            patch(
                "src.services.llm.handlers.databricks_retry_llm.renew_for_call",
                AsyncMock(),
            ),
        ):
            asyncio.run(llm.acall(_two_system_prompts()))

        roles = [m["role"] for m in sent.call_args.args[0]]
        assert roles == ["system", "system", "user"]

    def test_acall_forwards_response_model(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        sent = AsyncMock(return_value="ok")
        with (
            patch.object(LLM, "acall", sent),
            patch(
                "src.services.llm.handlers.databricks_retry_llm.renew_for_call",
                AsyncMock(),
            ),
        ):
            asyncio.run(llm.acall([{"role": "user", "content": "hi"}]))

        assert "response_model" in sent.call_args.kwargs


class TestRetryLoopOutcomes:
    def test_a_placeholder_then_an_answer_returns_the_answer(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        with (
            patch.object(LLM, "call", side_effect=["Calling tools.", "Done."]) as sent,
            patch("time.sleep"),
        ):
            assert llm.call([{"role": "user", "content": "go"}]) == "Done."
        assert sent.call_count == 2

    def test_empty_on_every_attempt_returns_empty(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        with (
            patch.object(LLM, "call", return_value="") as sent,
            patch("time.sleep"),
        ):
            assert llm.call([{"role": "user", "content": "go"}]) == ""
        assert sent.call_count == llm.MAX_RETRIES

    def test_a_fallback_answer_wins_over_the_error(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        with (
            patch.object(LLM, "call", side_effect=Exception("model is overloaded")),
            patch.object(
                DatabricksRetryLLM, "_maybe_model_fallback", return_value="from B"
            ) as fallback,
            patch("time.sleep"),
        ):
            assert llm.call([{"role": "user", "content": "go"}]) == "from B"
        fallback.assert_called_once()

    def test_a_context_overflow_raises_the_context_length_error(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        overflow = Exception("maximum context length is 8192 tokens")
        with (
            patch.object(LLM, "call", side_effect=overflow),
            patch.object(
                DatabricksRetryLLM, "_maybe_model_fallback", return_value=NO_FALLBACK
            ),
            patch("time.sleep"),
            pytest.raises(LLMContextLengthExceededError) as raised,
        ):
            llm.call([{"role": "user", "content": "go"}])
        assert raised.value.__cause__ is overflow

    def test_a_non_retryable_error_is_raised_as_it_was(self):
        llm = _llm("databricks/databricks-claude-sonnet-4-6")
        error = ValueError("bad request: unknown field")
        with (
            patch.object(LLM, "call", side_effect=error) as sent,
            patch.object(
                DatabricksRetryLLM, "_maybe_model_fallback", return_value=NO_FALLBACK
            ),
            patch("time.sleep"),
            pytest.raises(ValueError) as raised,
        ):
            llm.call([{"role": "user", "content": "go"}])
        assert raised.value is error
        assert sent.call_count == 1


class TestSanitizeMessages:
    def test_untouched_messages_keep_their_identity(self):
        user = {"role": "user", "content": "hi"}
        answer = {"role": "assistant", "content": "hello"}
        follow_up = {"role": "user", "content": "more"}
        messages = [user, answer, follow_up]

        sanitize_messages_for_databricks(messages)

        assert messages[0] is user and messages[1] is answer

    def test_an_empty_assistant_turn_without_tool_calls_is_dropped(self):
        messages = [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "  "},
            {"role": "user", "content": "again"},
        ]
        sanitize_messages_for_databricks(messages)
        assert [m["role"] for m in messages] == ["user", "user"]

    def test_a_non_dict_last_message_is_left_alone(self):
        messages = [{"role": "user", "content": "hi"}, "raw text"]
        assert sanitize_messages_for_databricks(messages) == [
            {"role": "user", "content": "hi"},
            "raw text",
        ]


class TestErrorClassification:
    @pytest.mark.parametrize(
        "text", ["429 too many requests", "request_limit_exceeded", "ratelimit"]
    )
    def test_rate_limits_are_rate_limits_and_retryable(self, text):
        assert is_rate_limit_error(text)
        assert is_retryable_error(text)

    @pytest.mark.parametrize("text", ["token expired", "401 unauthorized"])
    def test_auth_errors(self, text):
        assert is_auth_error(text)
        assert not is_rate_limit_error(text)

    def test_the_context_hint_starts_with_the_recovery_phrase(self):
        hint = context_length_hint("maximum context length is 8192 tokens")
        assert hint == CONTEXT_LENGTH_HINT
        assert hint.lower().startswith("context length exceeded")
        assert context_length_hint("connection reset") is None
