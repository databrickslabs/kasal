"""MCPTool, and how an MCP input schema becomes tool parameters."""

from typing import Any, Dict
from unittest.mock import AsyncMock, Mock

import pytest

from src.services.tools.mcp_adapter import MCPAdapter, MCPTool


class TestMCPTool:
    """Test suite for MCPTool."""

    @pytest.fixture
    def tool_wrapper(self) -> Dict[str, Any]:
        """Create a test tool wrapper."""
        return {
            "name": "test_tool",
            "description": "A test tool",
            "input_schema": {"type": "object"},
            "mcp_tool": Mock(),
            "adapter": Mock(),
        }

    def test_tool_initialization(self, tool_wrapper):
        """Test MCPTool initialization."""
        tool = MCPTool(tool_wrapper)

        assert tool.name == "test_tool"
        assert tool.description == "A test tool"
        assert tool.input_schema == {"type": "object"}
        assert tool.mcp_tool is not None
        assert tool.adapter is not None

    def test_tool_initialization_defaults(self):
        """Test MCPTool initialization with defaults."""
        tool = MCPTool({})

        assert tool.name == "unknown"
        assert tool.description == ""
        assert tool.input_schema == {}
        assert tool.mcp_tool is None
        assert tool.adapter is None

    @pytest.mark.asyncio
    async def test_execute_success(self, tool_wrapper):
        """Test successful tool execution."""
        mock_adapter = AsyncMock()
        mock_adapter.execute_tool = AsyncMock(return_value="Success")
        tool_wrapper["adapter"] = mock_adapter

        tool = MCPTool(tool_wrapper)
        result = await tool.execute({"input": "test"})

        assert result == "Success"
        mock_adapter.execute_tool.assert_called_once_with(
            "test_tool", {"input": "test"}
        )

    @pytest.mark.asyncio
    async def test_execute_no_adapter(self, tool_wrapper):
        """Test tool execution without adapter."""
        tool_wrapper["adapter"] = None
        tool = MCPTool(tool_wrapper)

        with pytest.raises(ValueError, match="No MCP adapter available"):
            await tool.execute({"input": "test"})

    @pytest.mark.asyncio
    async def test_execute_exception(self, tool_wrapper):
        """Test tool execution with exception."""
        mock_adapter = AsyncMock()
        mock_adapter.execute_tool = AsyncMock(side_effect=Exception("Execution failed"))
        tool_wrapper["adapter"] = mock_adapter

        tool = MCPTool(tool_wrapper)

        with pytest.raises(Exception, match="Execution failed"):
            await tool.execute({"input": "test"})

    def test_str_representation(self, tool_wrapper):
        """Test string representation of MCPTool."""
        tool = MCPTool(tool_wrapper)

        assert str(tool) == "MCPTool(name=test_tool, description=A test tool)"


class TestConvertParameters:
    """Test _convert_parameters type conversion logic."""

    @pytest.fixture
    def adapter(self) -> MCPAdapter:
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "headers": {"Authorization": "Bearer tok"},
            }
        )
        return adapter

    def test_no_schema_returns_original(self, adapter):
        """When no schema found for tool, return params as-is."""
        params = {"a": "1"}
        result = adapter._convert_parameters("unknown_tool", params)
        assert result == params

    def test_no_properties_returns_original(self, adapter):
        """When schema has no properties, return params as-is."""
        adapter._tool_schemas["tool"] = {"type": "object"}
        result = adapter._convert_parameters("tool", {"a": "1"})
        assert result == {"a": "1"}

    def test_convert_number(self, adapter):
        """String to float conversion."""
        adapter._tool_schemas["tool"] = {"properties": {"val": {"type": "number"}}}
        result = adapter._convert_parameters("tool", {"val": "3.14"})
        assert result == {"val": 3.14}

    def test_convert_number_non_string(self, adapter):
        """Non-string number stays as float."""
        adapter._tool_schemas["tool"] = {"properties": {"val": {"type": "number"}}}
        result = adapter._convert_parameters("tool", {"val": 5})
        assert result == {"val": 5.0}

    def test_convert_integer(self, adapter):
        """String to int conversion."""
        adapter._tool_schemas["tool"] = {"properties": {"val": {"type": "integer"}}}
        result = adapter._convert_parameters("tool", {"val": "42"})
        assert result == {"val": 42}

    def test_convert_integer_non_string(self, adapter):
        """Non-string int stays as int."""
        adapter._tool_schemas["tool"] = {"properties": {"val": {"type": "integer"}}}
        result = adapter._convert_parameters("tool", {"val": 7})
        assert result == {"val": 7}

    def test_convert_boolean_true(self, adapter):
        """String 'true'/'1'/'yes' to True."""
        adapter._tool_schemas["tool"] = {"properties": {"flag": {"type": "boolean"}}}
        for val in ("true", "True", "1", "yes"):
            result = adapter._convert_parameters("tool", {"flag": val})
            assert result == {"flag": True}, f"Failed for {val}"

    def test_convert_boolean_false(self, adapter):
        """Other strings convert to False."""
        adapter._tool_schemas["tool"] = {"properties": {"flag": {"type": "boolean"}}}
        result = adapter._convert_parameters("tool", {"flag": "false"})
        assert result == {"flag": False}

    def test_convert_boolean_non_string(self, adapter):
        """Non-string bool stays as bool."""
        adapter._tool_schemas["tool"] = {"properties": {"flag": {"type": "boolean"}}}
        result = adapter._convert_parameters("tool", {"flag": 1})
        assert result == {"flag": True}

    def test_convert_array_from_json_string(self, adapter):
        """JSON string parsed to array."""
        adapter._tool_schemas["tool"] = {"properties": {"items": {"type": "array"}}}
        result = adapter._convert_parameters("tool", {"items": "[1, 2, 3]"})
        assert result == {"items": [1, 2, 3]}

    def test_convert_array_invalid_json(self, adapter):
        """Invalid JSON string for array is skipped."""
        adapter._tool_schemas["tool"] = {"properties": {"items": {"type": "array"}}}
        result = adapter._convert_parameters("tool", {"items": "not-json"})
        assert "items" not in result

    def test_convert_array_non_string(self, adapter):
        """Non-string array passed through."""
        adapter._tool_schemas["tool"] = {"properties": {"items": {"type": "array"}}}
        result = adapter._convert_parameters("tool", {"items": [1, 2]})
        assert result == {"items": [1, 2]}

    def test_convert_object_from_json_string(self, adapter):
        """JSON string parsed to object."""
        adapter._tool_schemas["tool"] = {"properties": {"config": {"type": "object"}}}
        result = adapter._convert_parameters("tool", {"config": '{"a": 1}'})
        assert result == {"config": {"a": 1}}

    def test_convert_object_invalid_json(self, adapter):
        """Invalid JSON string for object is skipped."""
        adapter._tool_schemas["tool"] = {"properties": {"config": {"type": "object"}}}
        result = adapter._convert_parameters("tool", {"config": "{bad}"})
        assert "config" not in result

    def test_convert_object_non_string(self, adapter):
        """Non-string object passed through."""
        adapter._tool_schemas["tool"] = {"properties": {"config": {"type": "object"}}}
        result = adapter._convert_parameters("tool", {"config": {"a": 1}})
        assert result == {"config": {"a": 1}}

    def test_string_type_passthrough(self, adapter):
        """String type stays as-is."""
        adapter._tool_schemas["tool"] = {"properties": {"name": {"type": "string"}}}
        result = adapter._convert_parameters("tool", {"name": "hello"})
        assert result == {"name": "hello"}

    def test_unknown_type_passthrough(self, adapter):
        """Unknown type stays as-is."""
        adapter._tool_schemas["tool"] = {"properties": {"x": {"type": "custom"}}}
        result = adapter._convert_parameters("tool", {"x": "val"})
        assert result == {"x": "val"}

    def test_no_type_in_schema(self, adapter):
        """Parameter with no type in schema passes through."""
        adapter._tool_schemas["tool"] = {"properties": {"x": {}}}
        result = adapter._convert_parameters("tool", {"x": "val"})
        assert result == {"x": "val"}

    def test_skip_none_values(self, adapter):
        """None values are skipped."""
        adapter._tool_schemas["tool"] = {"properties": {"a": {"type": "string"}}}
        result = adapter._convert_parameters("tool", {"a": None})
        assert result == {}

    def test_skip_empty_string(self, adapter):
        """Empty strings are skipped."""
        adapter._tool_schemas["tool"] = {"properties": {"a": {"type": "string"}}}
        result = adapter._convert_parameters("tool", {"a": ""})
        assert result == {}

    def test_skip_null_string(self, adapter):
        """'null' string values are skipped."""
        adapter._tool_schemas["tool"] = {"properties": {"a": {"type": "string"}}}
        result = adapter._convert_parameters("tool", {"a": "null"})
        assert result == {}

    def test_enum_validation_valid(self, adapter):
        """Valid enum value passes."""
        adapter._tool_schemas["tool"] = {
            "properties": {"color": {"type": "string", "enum": ["red", "blue"]}}
        }
        result = adapter._convert_parameters("tool", {"color": "red"})
        assert result == {"color": "red"}

    def test_enum_validation_invalid(self, adapter):
        """Invalid enum value is removed."""
        adapter._tool_schemas["tool"] = {
            "properties": {"color": {"type": "string", "enum": ["red", "blue"]}}
        }
        result = adapter._convert_parameters("tool", {"color": "green"})
        assert "color" not in result

    def test_conversion_error_skips_param(self, adapter):
        """ValueError during conversion skips the parameter."""
        adapter._tool_schemas["tool"] = {"properties": {"val": {"type": "integer"}}}
        result = adapter._convert_parameters("tool", {"val": "not-a-number"})
        assert "val" not in result

    def test_multiple_params_mixed(self, adapter):
        """Multiple parameters with different types convert correctly."""
        adapter._tool_schemas["tool"] = {
            "properties": {
                "count": {"type": "integer"},
                "name": {"type": "string"},
                "active": {"type": "boolean"},
                "skip": {"type": "string"},
            }
        }
        result = adapter._convert_parameters(
            "tool",
            {
                "count": "5",
                "name": "test",
                "active": "true",
                "skip": None,
            },
        )
        assert result == {"count": 5, "name": "test", "active": True}

    def test_skipped_params_logged(self, adapter):
        """Parameters that are skipped get logged (coverage for log branch)."""
        adapter._tool_schemas["tool"] = {"properties": {"a": {"type": "string"}}}
        # Pass a param not in properties (will be kept) + one None (will be skipped)
        result = adapter._convert_parameters("tool", {"a": None, "b": "val"})
        # 'a' skipped (None), 'b' kept (no type restriction)
        assert "a" not in result
        assert result["b"] == "val"

    def test_outer_exception_returns_original(self, adapter):
        """If an unexpected exception occurs, return original params."""
        adapter._tool_schemas["tool"] = {
            "properties": "not-a-dict"  # Will cause iteration error
        }
        params = {"a": "1"}
        result = adapter._convert_parameters("tool", params)
        assert result == params
