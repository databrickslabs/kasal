"""Message sanitization DatabricksRetryLLM applies before every call."""

from unittest.mock import MagicMock, Mock, patch

import pytest

from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM

from .support import sent_messages


class TestSanitizeMessagesForDatabricks:
    """Test suite for DatabricksRetryLLM._sanitize_messages_for_databricks."""

    def test_returns_none_for_none_input(self):
        assert DatabricksRetryLLM._sanitize_messages_for_databricks(None) is None

    def test_returns_empty_for_empty_list(self):
        assert DatabricksRetryLLM._sanitize_messages_for_databricks([]) == []

    def test_passthrough_for_non_list(self):
        assert (
            DatabricksRetryLLM._sanitize_messages_for_databricks("not a list")
            == "not a list"
        )

    def test_leaves_normal_messages_unchanged(self):
        msgs = [
            {"role": "system", "content": "You are helpful."},
            {"role": "user", "content": "Hello"},
            {"role": "assistant", "content": "Hi there!"},
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        # Conversation ends with assistant → continuation prompt appended
        assert len(msgs) == 4
        assert msgs[2]["content"] == "Hi there!"
        assert msgs[3]["role"] == "user"

    def test_fixes_assistant_content_none_with_tool_calls(self):
        msgs = [
            {"role": "user", "content": "Do something"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [{"id": "1", "function": {"name": "f"}}],
            },
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        # Content fixed + continuation prompt appended (ends with assistant)
        assert len(msgs) == 3
        assert msgs[1]["content"] == "Calling tools."
        assert msgs[1]["tool_calls"] == [{"id": "1", "function": {"name": "f"}}]
        assert msgs[2]["role"] == "user"

    def test_fixes_assistant_empty_string_with_tool_calls(self):
        msgs = [
            {"role": "assistant", "content": "", "tool_calls": [{"id": "1"}]},
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        assert msgs[0]["content"] == "Calling tools."

    def test_fixes_assistant_whitespace_with_tool_calls(self):
        msgs = [
            {"role": "assistant", "content": "   ", "tool_calls": [{"id": "1"}]},
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        assert msgs[0]["content"] == "Calling tools."

    def test_removes_assistant_empty_content_no_tool_calls(self):
        msgs = [
            {"role": "user", "content": "Hello"},
            {"role": "assistant", "content": None},
            {"role": "user", "content": "Try again"},
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        assert len(msgs) == 2
        assert msgs[0]["role"] == "user"
        assert msgs[1]["content"] == "Try again"

    def test_modifies_list_in_place(self):
        original = [
            {"role": "assistant", "content": None, "tool_calls": [{"id": "1"}]},
        ]
        result = DatabricksRetryLLM._sanitize_messages_for_databricks(original)
        assert result is original
        assert original[0]["content"] == "Calling tools."

    def test_leaves_the_cache_breakpoint_hint_to_the_transport(self):
        """The transport owns CrewAI's hint (core/llm/transport/prompt_cache.py):
        it translates it for Claude and strips it for everything else. Removing
        it here, before the transport sees it, cost Claude a cache breakpoint."""
        original = {"role": "user", "content": "hi", "cache_breakpoint": True}
        msgs = [
            {"role": "system", "content": "sys", "cache_breakpoint": True},
            original,
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        assert msgs[0]["cache_breakpoint"] is True
        assert msgs[1] is original and original["cache_breakpoint"] is True

    def test_handles_non_dict_items(self):
        msgs = ["plain string", {"role": "user", "content": "Hello"}]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        assert len(msgs) == 2
        assert msgs[0] == "plain string"

    def test_does_not_touch_user_or_system_messages(self):
        msgs = [
            {"role": "system", "content": None},
            {"role": "user", "content": None},
        ]
        DatabricksRetryLLM._sanitize_messages_for_databricks(msgs)
        assert len(msgs) == 2
        assert msgs[0]["content"] is None
        assert msgs[1]["content"] is None


class TestFixMessageFormatForLlama:
    """Test suite for DatabricksRetryLLM._fix_message_format_for_llama."""

    @pytest.fixture
    def mock_llm(self):
        """Create a mock DatabricksRetryLLM with minimal setup."""
        llm = MagicMock(spec=DatabricksRetryLLM)
        llm._original_model_name = "test-model"
        llm._fix_message_format_for_llama = (
            DatabricksRetryLLM._fix_message_format_for_llama.__get__(llm)
        )
        return llm

    def test_non_llama_model_unchanged(self, mock_llm):
        """Verify non-Llama models don't get message format fixes."""
        mock_llm._original_model_name = "databricks-claude-sonnet"
        messages = [
            {"role": "user", "content": "Hello"},
            {"role": "assistant", "content": "Hi"},
        ]
        mock_log = MagicMock()
        result = mock_llm._fix_message_format_for_llama(messages, mock_log)
        assert result == messages  # unchanged
        assert len(result) == 2

    def test_llama_model_adds_continuation_prompt(self, mock_llm):
        """Verify Llama models get continuation prompt when last message is assistant."""
        mock_llm._original_model_name = "databricks-llama-4-maverick"
        messages = [
            {"role": "user", "content": "Hello"},
            {"role": "assistant", "content": "Hi"},
        ]
        mock_log = MagicMock()
        result = mock_llm._fix_message_format_for_llama(messages, mock_log)
        assert len(result) == 3
        assert result[2]["role"] == "user"
        assert "continue" in result[2]["content"].lower()

    def test_llama_model_unchanged_when_last_is_user(self, mock_llm):
        """Verify Llama models don't need fix when last message is user."""
        mock_llm._original_model_name = "databricks-llama-4-maverick"
        messages = [{"role": "user", "content": "Hello"}]
        mock_log = MagicMock()
        result = mock_llm._fix_message_format_for_llama(messages, mock_log)
        assert result == messages


class TestEngineToolCallsWithContent:
    """Regression guard replacing the crewAI-era apply_tool_calls_fix patch:
    kasal_engine must execute tool_calls even when the same response also
    carries content text (Claude commonly returns both)."""

    def test_tool_calls_execute_when_content_present(self):
        from types import SimpleNamespace
        from unittest.mock import PropertyMock

        from src.core.llm.transport import OpenAICompletion

        llm = OpenAICompletion(model="gpt-4o")

        tool_call = SimpleNamespace(
            id="call_1",
            function=SimpleNamespace(name="my_tool", arguments="{}"),
        )
        first = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(
                        content="I'll call the tool now.", tool_calls=[tool_call]
                    )
                )
            ],
            usage=None,
        )
        final = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content="done", tool_calls=None)
                )
            ],
            usage=None,
        )
        fake_client = SimpleNamespace(
            chat=SimpleNamespace(
                completions=SimpleNamespace(create=Mock(side_effect=[first, final]))
            )
        )
        executed = []

        with patch.object(
            OpenAICompletion,
            "client",
            new_callable=PropertyMock,
            return_value=fake_client,
        ):
            text, usage, call_type = llm._call_completions_api(
                [{"role": "user", "content": "hi"}],
                [
                    {
                        "type": "function",
                        "function": {"name": "my_tool", "parameters": {}},
                    }
                ],
                {"my_tool": lambda **kw: executed.append(1) or "tool-result"},
            )

        assert executed, "tool_calls were dropped despite content text being present"
        assert text == "done"


class TestCacheHintReachesTheTransport:
    def test_databricks_claude_keeps_the_task_prompt_breakpoint(self):
        sent = sent_messages("databricks/databricks-claude-sonnet-4-5")
        task = sent[1]
        assert task["role"] == "user"
        assert task["content"][-1]["cache_control"] == {"type": "ephemeral"}
        assert task["content"][-1]["text"] == "The task prompt."
        assert all("cache_breakpoint" not in m for m in sent)

    def test_non_claude_endpoint_gets_no_hint_and_no_marker(self):
        sent = sent_messages("databricks/databricks-llama-4-maverick")
        assert all("cache_breakpoint" not in m for m in sent)
        assert "cache_control" not in repr(sent)
        assert sent[1] == {"role": "user", "content": "The task prompt."}


class TestGeminiSanitizationRunsInCall:
    """The Gemini fixes must run on the path the request actually takes.

    They used to live only inside a ``litellm.completion`` monkey patch, which the
    engine bypasses entirely — so a Databricks-served Gemini model reached the
    endpoint with multiple system prompts (only one is supported) and $defs/$ref
    left in its tool schemas (rejected). ``call()`` now applies both.
    """

    def _llm(self, model):
        with patch("src.services.llm.handlers.databricks_retry_llm.litellm"):
            return DatabricksRetryLLM(model=model, api_key="k")

    def test_call_merges_system_messages_for_gemini(self):
        llm = self._llm("databricks/databricks-gemini-3-5-flash")
        messages = [
            {"role": "system", "content": "You are an agent."},
            {"role": "user", "content": "Hello"},
            {"role": "system", "content": "Be concise."},
        ]
        with patch(
            "src.services.llm.handlers.databricks_retry_llm.LLM.call", return_value="ok"
        ) as mock_call:
            llm.call(messages)

        sent = mock_call.call_args[0][0]
        assert [m["role"] for m in sent].count("system") == 1
        assert "You are an agent." in sent[0]["content"]
        assert "Be concise." in sent[0]["content"]

    def test_call_resolves_ref_in_tool_schema_for_gemini(self):
        llm = self._llm("databricks/databricks-gemini-3-5-flash")
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "search",
                    "parameters": {
                        "$defs": {"Q": {"type": "string"}},
                        "type": "object",
                        "properties": {"q": {"$ref": "#/$defs/Q"}},
                    },
                },
            }
        ]
        with patch(
            "src.services.llm.handlers.databricks_retry_llm.LLM.call", return_value="ok"
        ):
            llm.call([{"role": "user", "content": "hi"}], tools=tools)

        params = tools[0]["function"]["parameters"]
        assert "$defs" not in params
        assert params["properties"]["q"] == {"type": "string"}

    def test_non_gemini_model_is_untouched(self):
        llm = self._llm("databricks/databricks-claude-sonnet-4-6")
        messages = [
            {"role": "system", "content": "one"},
            {"role": "system", "content": "two"},
            {"role": "user", "content": "hi"},
        ]
        with patch(
            "src.services.llm.handlers.databricks_retry_llm.LLM.call", return_value="ok"
        ) as mock_call:
            llm.call(messages)

        assert [m["role"] for m in mock_call.call_args[0][0]].count("system") == 2
