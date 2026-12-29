"""Tool-schema and message shaping helpers for Databricks-served models."""

from src.services.llm.handlers.databricks_payload import (
    is_gemini_model,
    resolve_schema_refs,
    sanitize_tools_for_gemini,
    strip_tool_strict,
)


class TestResolveSchemaRefs:
    """Test suite for _resolve_schema_refs helper."""

    def test_returns_non_dict_unchanged(self):
        assert resolve_schema_refs("hello") == "hello"
        assert resolve_schema_refs(42) == 42
        assert resolve_schema_refs(None) is None

    def test_schema_without_refs_unchanged(self):
        schema = {"type": "object", "properties": {"name": {"type": "string"}}}
        assert resolve_schema_refs(schema) == schema

    def test_resolves_simple_ref(self):
        schema = {
            "$defs": {
                "Foo": {"type": "object", "properties": {"x": {"type": "integer"}}}
            },
            "type": "object",
            "properties": {
                "bar": {"$ref": "#/$defs/Foo"},
            },
        }
        result = resolve_schema_refs(schema)
        assert "$defs" not in result
        assert "$ref" not in result["properties"]["bar"]
        assert result["properties"]["bar"]["type"] == "object"
        assert result["properties"]["bar"]["properties"]["x"]["type"] == "integer"

    def test_resolves_nested_refs(self):
        schema = {
            "$defs": {
                "Inner": {"type": "string"},
                "Outer": {
                    "type": "object",
                    "properties": {"val": {"$ref": "#/$defs/Inner"}},
                },
            },
            "type": "object",
            "properties": {
                "nested": {"$ref": "#/$defs/Outer"},
            },
        }
        result = resolve_schema_refs(schema)
        assert "$defs" not in result
        nested = result["properties"]["nested"]
        assert nested["type"] == "object"
        assert nested["properties"]["val"]["type"] == "string"

    def test_resolves_refs_in_arrays(self):
        schema = {
            "$defs": {"Item": {"type": "string"}},
            "type": "array",
            "items": {"$ref": "#/$defs/Item"},
        }
        result = resolve_schema_refs(schema)
        assert result["items"]["type"] == "string"
        assert "$defs" not in result

    def test_preserves_sibling_keys_alongside_ref(self):
        schema = {
            "$defs": {"Base": {"type": "object"}},
            "type": "object",
            "properties": {
                "field": {"$ref": "#/$defs/Base", "description": "custom desc"},
            },
        }
        result = resolve_schema_refs(schema)
        field = result["properties"]["field"]
        assert field["type"] == "object"
        assert field["description"] == "custom desc"

    def test_handles_definitions_key(self):
        """Also handles 'definitions' (JSON Schema draft-07 style)."""
        schema = {
            "definitions": {"Baz": {"type": "number"}},
            "type": "object",
            "properties": {
                "val": {"$ref": "#/definitions/Baz"},
            },
        }
        result = resolve_schema_refs(schema)
        assert "definitions" not in result
        assert result["properties"]["val"]["type"] == "number"

    def test_missing_ref_resolves_to_empty(self):
        schema = {
            "$defs": {},
            "type": "object",
            "properties": {
                "missing": {"$ref": "#/$defs/NonExistent"},
            },
        }
        result = resolve_schema_refs(schema)
        assert result["properties"]["missing"] == {}


class TestIsGeminiModel:
    """Test suite for _is_gemini_model helper."""

    def test_gemini_models(self):
        assert is_gemini_model("databricks-gemini-2-5-flash") is True
        assert is_gemini_model("gemini-pro") is True
        assert is_gemini_model("GEMINI-1.5-PRO") is True
        assert is_gemini_model("databricks/gemini-2.0-flash") is True

    def test_non_gemini_models(self):
        assert is_gemini_model("databricks-claude-sonnet") is False
        assert is_gemini_model("gpt-4") is False
        assert is_gemini_model("llama-4-maverick") is False

    def test_empty_and_none(self):
        assert is_gemini_model("") is False
        assert is_gemini_model(None) is False


class TestStripToolStrict:
    """Test suite for _strip_tool_strict helper.

    CrewAI stamps ``"strict": True`` inside every tool's ``function`` schema;
    Databricks endpoints reject it with 400
    ``tools.0.custom.strict: Extra inputs are not permitted``.
    """

    def test_removes_strict_from_function_schema(self):
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "my_tool",
                    "description": "d",
                    "parameters": {"type": "object", "properties": {}},
                    "strict": True,
                },
            }
        ]
        strip_tool_strict(tools)
        assert "strict" not in tools[0]["function"]
        # The rest of the schema is preserved.
        assert tools[0]["function"]["name"] == "my_tool"

    def test_removes_top_level_strict(self):
        tools = [{"type": "custom", "strict": True, "name": "t"}]
        strip_tool_strict(tools)
        assert "strict" not in tools[0]

    def test_no_op_when_no_strict(self):
        tools = [{"type": "function", "function": {"name": "clean"}}]
        strip_tool_strict(tools)
        assert tools == [{"type": "function", "function": {"name": "clean"}}]

    def test_no_op_when_tools_none_or_empty(self):
        strip_tool_strict(None)  # no error
        strip_tool_strict([])  # no error

    def test_skips_non_dict_tools(self):
        tools = ["nope", {"function": {"name": "f", "strict": True}}]
        strip_tool_strict(tools)
        assert tools[0] == "nope"
        assert "strict" not in tools[1]["function"]


class TestSanitizeToolsForGemini:
    """Test suite for _sanitize_tools_for_gemini helper."""

    def test_no_op_for_non_gemini_model(self):
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "test",
                    "parameters": {
                        "$defs": {"Foo": {"type": "string"}},
                        "type": "object",
                        "properties": {"a": {"$ref": "#/$defs/Foo"}},
                    },
                },
            }
        ]
        import copy

        original = copy.deepcopy(tools)
        sanitize_tools_for_gemini(tools, "databricks-claude-sonnet")
        assert tools == original  # unchanged

    def test_resolves_refs_for_gemini_model(self):
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "test_tool",
                    "parameters": {
                        "$defs": {
                            "Entity": {
                                "type": "object",
                                "properties": {"name": {"type": "string"}},
                            }
                        },
                        "type": "object",
                        "properties": {
                            "entity": {"$ref": "#/$defs/Entity"},
                        },
                    },
                },
            }
        ]
        sanitize_tools_for_gemini(tools, "databricks-gemini-2-5-flash")

        params = tools[0]["function"]["parameters"]
        assert "$defs" not in params
        assert "$ref" not in params["properties"]["entity"]
        assert params["properties"]["entity"]["type"] == "object"

    def test_no_op_when_tools_is_none(self):
        sanitize_tools_for_gemini(None, "databricks-gemini-2-5-flash")  # no error

    def test_no_op_when_tools_is_empty(self):
        sanitize_tools_for_gemini([], "databricks-gemini-2-5-flash")  # no error

    def test_skips_non_dict_tools(self):
        tools = ["not a dict", {"function": {"name": "f", "parameters": {}}}]
        sanitize_tools_for_gemini(tools, "gemini-pro")  # no error
        assert tools[0] == "not a dict"

    def test_skips_tools_without_refs(self):
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "clean_tool",
                    "parameters": {
                        "type": "object",
                        "properties": {"x": {"type": "integer"}},
                    },
                },
            }
        ]
        import copy

        original = copy.deepcopy(tools)
        sanitize_tools_for_gemini(tools, "gemini-pro")
        assert tools == original  # unchanged since no $defs/$ref

    def test_modifies_tools_in_place(self):
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "test",
                    "parameters": {
                        "$defs": {"X": {"type": "string"}},
                        "type": "object",
                        "properties": {"v": {"$ref": "#/$defs/X"}},
                    },
                },
            }
        ]
        sanitize_tools_for_gemini(tools, "gemini-pro")
        # The original list/dict is modified in-place
        assert "$defs" not in tools[0]["function"]["parameters"]


class TestMergeSystemMessagesForGemini:
    """Cover databricks_payload.merge_system_messages_for_gemini."""

    def test_merges_multiple_system_messages(self):
        """Multiple system messages are merged into one for Gemini."""
        from src.services.llm.handlers.databricks_payload import (
            merge_system_messages_for_gemini,
        )

        messages = [
            {"role": "system", "content": "You are an agent."},
            {"role": "user", "content": "Hello"},
            {"role": "system", "content": "Be concise."},
        ]
        result = merge_system_messages_for_gemini(
            messages, "databricks-gemini-2-5-flash"
        )
        # Should have 1 system + 1 user
        assert len(result) == 2
        assert result[0]["role"] == "system"
        assert "You are an agent." in result[0]["content"]
        assert "Be concise." in result[0]["content"]
        assert result[1]["role"] == "user"

    def test_single_system_message_unchanged(self):
        """Single system message is not modified."""
        from src.services.llm.handlers.databricks_payload import (
            merge_system_messages_for_gemini,
        )

        messages = [
            {"role": "system", "content": "One system prompt."},
            {"role": "user", "content": "Hi"},
        ]
        original_len = len(messages)
        merge_system_messages_for_gemini(messages, "gemini-pro")
        assert len(messages) == original_len

    def test_noop_for_non_gemini_model(self):
        """No-op for non-Gemini models."""
        from src.services.llm.handlers.databricks_payload import (
            merge_system_messages_for_gemini,
        )

        messages = [
            {"role": "system", "content": "Prompt 1"},
            {"role": "system", "content": "Prompt 2"},
        ]
        original = messages.copy()
        merge_system_messages_for_gemini(messages, "databricks-claude-sonnet")
        assert messages == original

    def test_noop_for_empty_messages(self):
        """No-op for empty messages list."""
        from src.services.llm.handlers.databricks_payload import (
            merge_system_messages_for_gemini,
        )

        messages = []
        merge_system_messages_for_gemini(messages, "gemini-pro")
        assert messages == []

    def test_filters_empty_system_content(self):
        """System messages with empty content are excluded from merge."""
        from src.services.llm.handlers.databricks_payload import (
            merge_system_messages_for_gemini,
        )

        messages = [
            {"role": "system", "content": "Real prompt"},
            {"role": "system", "content": ""},  # empty content
            {"role": "user", "content": "Hi"},
        ]
        merge_system_messages_for_gemini(messages, "gemini-pro")
        # Only 1 non-empty system message, so no merge happens
        assert len(messages) == 3  # unchanged (only 1 non-empty system)
