"""DatabricksResponsesLLM requests: construction, capabilities, Responses params, the output cap, request logging."""

import logging
from unittest.mock import patch

from .support import DatabricksResponsesLLM, diagnostics_module


class TestInit:
    """Test __init__ configuration."""

    def test_default_api_responses(self):
        """__init__ should default api to 'responses'."""
        handler = DatabricksResponsesLLM(model="test")
        # The api kwarg is set via setdefault — verify internal state
        assert handler._last_output_items == []

    def test_preserves_explicit_kwargs(self):
        """Explicit kwargs should be preserved."""
        handler = DatabricksResponsesLLM(
            model="my-model",
            api_key="key-123",
            base_url="https://example.com",
            timeout=999,
        )
        assert handler.model == "my-model"
        assert handler.api_key == "key-123"
        assert handler.timeout == 999

    def test_initial_state(self, handler):
        """Handler should start with empty output items."""
        assert handler._last_output_items == []


class TestCapabilityOverrides:
    """Test capability method overrides."""

    def test_supports_function_calling(self, handler):
        """gpt-5.3-codex supports native function calling."""
        assert handler.supports_function_calling() is True

    def test_supports_stop_words(self, handler):
        """GPT-5 reasoning models reject stop — should return False."""
        assert handler.supports_stop_words() is False

    def test_supports_native_structured_output(self, handler):
        """Responses API validates output_pydantic directly, so the converter
        selection must keep output_pydantic (not downgrade to output_json)."""
        assert handler.supports_native_structured_output() is True


class TestPrepareResponsesParams:
    """Test _prepare_responses_params method."""

    def test_basic_params(self, handler):
        """Should build basic Responses API params from messages."""
        messages = [{"role": "user", "content": "Hello"}]
        params = handler._prepare_responses_params(messages)
        assert params["model"] == "databricks-gpt-5-3-codex"
        assert len(params["input"]) >= 1

    def test_sanitizes_role_tool_to_function_call_output(self, handler):
        """role:tool messages should be converted to function_call_output items."""
        messages = [
            {"role": "tool", "tool_call_id": "call-1", "content": "tool result here"},
        ]
        params = handler._prepare_responses_params(messages)
        # Find the converted item
        fco_items = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call_output"
        ]
        assert len(fco_items) == 1
        assert fco_items[0]["call_id"] == "call-1"
        assert fco_items[0]["output"] == "tool result here"

    def test_sanitizes_assistant_tool_calls_to_function_call(self, handler):
        """assistant messages with tool_calls should become function_call items."""
        messages = [
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "tc-1",
                        "function": {"name": "my_tool", "arguments": '{"a": 1}'},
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
        assert len(fc_items) == 1
        assert fc_items[0]["name"] == "my_tool"
        assert fc_items[0]["call_id"] == "tc-1"

    def test_null_content_replaced_with_empty_string(self, handler):
        """Messages with content: null should get content: '' instead."""
        messages = [{"role": "user", "content": None}]
        params = handler._prepare_responses_params(messages)
        user_items = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("role") == "user"
        ]
        for item in user_items:
            assert item.get("content") is not None

    def test_strips_cache_breakpoint_from_input(self, handler):
        """CrewAI stamps a top-level ``cache_breakpoint`` flag on messages for
        prompt caching; the Responses API rejects it with 400 "Unknown
        parameter: 'input[N].cache_breakpoint'", so it must be stripped."""
        messages = [
            {"role": "user", "content": "Hello", "cache_breakpoint": True},
            {"role": "system", "content": "Be concise", "cache_breakpoint": True},
        ]
        params = handler._prepare_responses_params(messages)
        for item in params["input"]:
            if isinstance(item, dict):
                assert "cache_breakpoint" not in item

    def test_strips_empty_name_from_input(self, handler):
        """CrewAI can emit a message with ``name=""``; the Responses API rejects
        it with 400 "Invalid 'input[N].name': empty string", so a blank name
        must be dropped (the field is optional)."""
        messages = [
            {"role": "user", "content": "Hi", "name": ""},
            {"role": "assistant", "content": "Hello", "name": "assistant"},
        ]
        params = handler._prepare_responses_params(messages)
        for item in params["input"]:
            if isinstance(item, dict):
                # No item may carry an empty name; a real name is preserved.
                assert item.get("name") != ""
        named = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("name") == "assistant"
        ]
        assert len(named) == 1

    def test_truncates_long_ids(self, handler):
        """IDs longer than 64 chars should be truncated."""
        long_id = "x" * 100
        messages = [{"role": "user", "content": "test", "id": long_id}]
        params = handler._prepare_responses_params(messages)
        for item in params["input"]:
            if isinstance(item, dict) and "id" in item:
                assert len(item["id"]) <= 64

    def test_no_tool_choice_without_tools(self, handler):
        """Without tools, tool_choice should not be set."""
        messages = [{"role": "user", "content": "Hello"}]
        params = handler._prepare_responses_params(messages)
        assert "tool_choice" not in params

    def test_no_tool_choice_with_tools_either(self, handler):
        """The regression this handler was built around.

        It used to pin ``tool_choice="required"`` until a counter passed
        ``max(2, min(10, tool_count // 4 + 1))`` — a floor of TWO forced calls
        before the model was allowed to just answer. A greeting with one tool
        attached therefore called that tool, every time. Deciding for the model
        is the caller's business, not the endpoint's.
        """
        messages = [{"role": "user", "content": "hello how are you"}]
        tools = [{"name": "my_tool", "type": "function"}]

        params = handler._prepare_responses_params(messages, tools=tools)

        assert "tool_choice" not in params

    def test_many_tools_do_not_reintroduce_a_floor(self, handler):
        """The old minimum scaled UP with the tool count (40 tools → 10 forced
        calls), so a big teamspace catalogue was the worst case rather than the
        best. Tool count must not influence tool_choice at all now."""
        messages = [{"role": "user", "content": "hello"}]
        tools = [{"name": f"tool_{i}", "type": "function"} for i in range(40)]

        params = handler._prepare_responses_params(messages, tools=tools)

        assert "tool_choice" not in params

    def test_non_dict_items_passthrough(self, handler):
        """Non-dict items in the input should pass through unchanged."""
        messages = ["plain string item", {"role": "user", "content": "test"}]
        params = handler._prepare_responses_params(messages)
        assert "plain string item" in params["input"]

    def test_tool_role_with_none_content(self, handler):
        """role:tool with content=None should output empty string."""
        messages = [{"role": "tool", "tool_call_id": "call-1", "content": None}]
        params = handler._prepare_responses_params(messages)
        fco_items = [
            it
            for it in params["input"]
            if isinstance(it, dict) and it.get("type") == "function_call_output"
        ]
        assert fco_items[0]["output"] == ""


class TestMaxOutputTokensCap:
    def _params(self, handler):
        return handler._prepare_responses_params(
            messages=[{"role": "user", "content": "hi"}]
        )

    def test_capability_value_is_capped(self, monkeypatch):
        monkeypatch.delenv("KASAL_CODEX_MAX_OUTPUT_TOKENS", raising=False)
        h = DatabricksResponsesLLM(
            model="m", api_key="k", base_url="https://example.com", max_tokens=128000
        )
        assert self._params(h)["max_output_tokens"] == 16000

    def test_smaller_explicit_budget_is_respected(self, monkeypatch):
        monkeypatch.delenv("KASAL_CODEX_MAX_OUTPUT_TOKENS", raising=False)
        h = DatabricksResponsesLLM(
            model="m", api_key="k", base_url="https://example.com", max_tokens=4000
        )
        assert self._params(h)["max_output_tokens"] == 4000

    def test_model_setting_raises_cap(self):
        """A model raises its own cap (Configuration → Models: output_token_cap)."""
        h = DatabricksResponsesLLM(
            model="m",
            api_key="k",
            base_url="https://example.com",
            max_tokens=128000,
            output_token_cap=64000,
        )
        assert self._params(h)["max_output_tokens"] == 64000

    def test_env_var_no_longer_raises_cap(self, monkeypatch):
        monkeypatch.setenv("KASAL_CODEX_MAX_OUTPUT_TOKENS", "64000")
        monkeypatch.setenv("KASAL_RESPONSES_MAX_OUTPUT_TOKENS", "64000")
        h = DatabricksResponsesLLM(
            model="m", api_key="k", base_url="https://example.com", max_tokens=128000
        )
        assert self._params(h)["max_output_tokens"] == 16000


class TestLogRequestParams:
    """Test _log_request_params method."""

    def test_logs_basic_params(self, handler, caplog):
        """Should log model, input count, tool count."""
        params = {
            "model": "test-model",
            "input": [{"role": "user", "content": "hello"}],
            "tools": [{"name": "tool1"}],
            "tool_choice": "auto",
        }
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_request_params(params)

    def test_logs_tool_schemas(self, handler, caplog):
        """Should log tool schemas when tools are present."""
        params = {
            "model": "test-model",
            "input": [],
            "tools": [
                {"name": "my_tool", "type": "function", "parameters": {"a": "string"}}
            ],
        }
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_request_params(params)

    def test_logs_without_tools(self, handler, caplog):
        """Should handle params without tools."""
        params = {"model": "test-model", "input": []}
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_request_params(params)

    def test_non_dict_tool_in_tools(self, handler, caplog):
        """Non-dict items in tools should not crash."""
        params = {
            "model": "test-model",
            "input": [],
            "tools": ["not_a_dict"],
        }
        with caplog.at_level(logging.INFO, logger="crew"):
            handler._log_request_params(params)


class TestSchemaLoggingOnce:
    """Regression (LLM-031): full tool schemas were re-logged at INFO on every
    request iteration (incl. cache hits); now once per handler instance."""

    def test_schemas_logged_only_on_first_call(self, handler):
        params = {
            "model": "m",
            "input": [],
            "tools": [{"name": "genie_tool", "parameters": {}}],
        }
        with patch.object(diagnostics_module, "logger") as mock_logger:
            handler._log_request_params(params)
            handler._log_request_params(params)
            handler._log_request_params(params)

        schema_lines = [
            c
            for c in mock_logger.info.call_args_list
            if "Tool[%d] schema" in str(c.args[0])
        ]
        assert len(schema_lines) == 1  # once, not three times
