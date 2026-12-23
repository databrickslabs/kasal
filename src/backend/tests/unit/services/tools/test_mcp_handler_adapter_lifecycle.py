"""
Coverage tests for src/services/tools/mcp_handler.py
"""

import sys
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import src.services.tools.mcp_handler as mcp_handler

# ─── helpers ─────────────────────────────────────────────────────────────────


def reset_globals():
    mcp_handler._active_mcp_adapters.clear()
    mcp_handler._mcp_connection_pool.clear()


def make_mock_mcp_module(adapter=None):
    mock_adapter = adapter or MagicMock()
    # Satisfy _adapter_is_healthy: initialized, NO initialization_error, and a
    # non-empty tool list — an auto-generated Mock attribute would read as a
    # truthy error and the adapter would (correctly) never be pooled.
    mock_adapter._initialized = True
    mock_adapter.initialization_error = None
    mock_adapter.tools = [MagicMock()]
    mock_adapter.initialize = AsyncMock()
    mock_module = MagicMock()
    mock_module.MCPAdapter = MagicMock(return_value=mock_adapter)
    mock_module.MCPTool = MagicMock()
    return mock_module, mock_adapter


# ─── register_mcp_adapter ─────────────────────────────────────────────────────


def test_register_mcp_adapter():
    reset_globals()
    adapter = MagicMock()
    mcp_handler.register_mcp_adapter("test-id", adapter)
    assert "test-id" in mcp_handler._active_mcp_adapters
    assert mcp_handler._active_mcp_adapters["test-id"] is adapter


# ─── get_or_create_mcp_adapter ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_creates_new():
    reset_globals()
    mock_module, mock_adapter = make_mock_mcp_module()

    params = {"url": "http://example.com", "auth_type": "token"}
    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        await mcp_handler.get_or_create_mcp_adapter(params, adapter_id="my-id")

    assert "my-id" in mcp_handler._active_mcp_adapters


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_reuses_from_pool():
    reset_globals()
    # A pooled adapter is only reused when HEALTHY (_adapter_is_healthy):
    # initialized, no initialization_error, and discovered tools.
    mock_adapter = MagicMock()
    mock_adapter._initialized = True
    mock_adapter.initialization_error = None
    mock_adapter.tools = [MagicMock()]

    # HTTP pool keys carry an identity fingerprint (per-user OBO pooling);
    # with no credential material the fingerprint is 'noauth'.
    pool_key = "http://example.com_token_noauth"
    mcp_handler._mcp_connection_pool[pool_key] = mock_adapter

    params = {"url": "http://example.com", "auth_type": "token"}
    result = await mcp_handler.get_or_create_mcp_adapter(params)

    assert result is mock_adapter


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_pools_per_identity():
    """Two callers with DIFFERENT credentials must not share a pooled
    connection — a pooled connection's server-side identity is fixed when it
    opens (the per-user OBO 'does not own conversation' bug)."""
    reset_globals()
    pooled = MagicMock()
    pooled._initialized = True
    pooled.initialization_error = None
    pooled.tools = [MagicMock()]

    import hashlib

    fp_a = hashlib.sha256(b"Bearer token-user-a").hexdigest()[:12]
    mcp_handler._mcp_connection_pool[f"http://example.com_token_{fp_a}"] = pooled

    # Same URL/auth_type, user A's token → reused.
    params_a = {
        "url": "http://example.com",
        "auth_type": "token",
        "headers": {"Authorization": "Bearer token-user-a"},
    }
    assert await mcp_handler.get_or_create_mcp_adapter(params_a) is pooled

    # User B's token → different key → a NEW adapter (mocked), never A's.
    fresh = MagicMock()
    fresh._initialized = True
    fresh.initialization_error = None
    fresh.tools = [MagicMock()]
    fresh.initialize = AsyncMock()
    mock_module = MagicMock()
    mock_module.MCPAdapter = MagicMock(return_value=fresh)
    params_b = {
        "url": "http://example.com",
        "auth_type": "token",
        "headers": {"Authorization": "Bearer token-user-b"},
    }
    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        assert await mcp_handler.get_or_create_mcp_adapter(params_b) is fresh


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_removes_stale_from_pool():
    reset_globals()
    stale_adapter = MagicMock()
    stale_adapter._initialized = False

    pool_key = "http://example.com_token_noauth"
    mcp_handler._mcp_connection_pool[pool_key] = stale_adapter

    mock_new_adapter = MagicMock()
    mock_new_adapter._initialized = True
    mock_new_adapter.initialize = AsyncMock()

    mock_module = MagicMock()
    mock_module.MCPAdapter = MagicMock(return_value=mock_new_adapter)

    params = {"url": "http://example.com", "auth_type": "token"}
    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        result = await mcp_handler.get_or_create_mcp_adapter(params)

    # Stale was removed and new one added
    assert result is mock_new_adapter


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_stdio_key():
    reset_globals()
    mock_module, mock_adapter = make_mock_mcp_module()

    params = {"transport": "stdio", "command": ["python", "server.py"]}
    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        await mcp_handler.get_or_create_mcp_adapter(params)

    pool_key = "stdio_python server.py"
    assert pool_key in mcp_handler._mcp_connection_pool


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_stdio_string_command():
    reset_globals()
    mock_module, mock_adapter = make_mock_mcp_module()

    params = {"transport": "stdio", "command": "python server.py"}
    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        await mcp_handler.get_or_create_mcp_adapter(params)

    pool_key = "stdio_python server.py"
    assert pool_key in mcp_handler._mcp_connection_pool


@pytest.mark.asyncio
async def test_get_or_create_mcp_adapter_registers_with_id():
    reset_globals()
    mock_module, mock_adapter = make_mock_mcp_module()

    params = {"url": "http://example.com", "auth_type": "none"}
    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        await mcp_handler.get_or_create_mcp_adapter(params, adapter_id="adapter-42")

    assert "adapter-42" in mcp_handler._active_mcp_adapters


# ─── stop_all_adapters ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stop_all_adapters_empty():
    reset_globals()
    await mcp_handler.stop_all_adapters()
    assert len(mcp_handler._active_mcp_adapters) == 0


@pytest.mark.asyncio
async def test_stop_all_adapters_stops_pooled_and_tracked():
    reset_globals()
    mock_adapter = AsyncMock()
    mock_adapter.stop = AsyncMock()
    mcp_handler._mcp_connection_pool["key1"] = mock_adapter
    mcp_handler._active_mcp_adapters["id1"] = mock_adapter

    with patch("src.services.tools.mcp_handler.stop_mcp_adapter", new=AsyncMock()):
        await mcp_handler.stop_all_adapters()

    assert len(mcp_handler._active_mcp_adapters) == 0
    assert len(mcp_handler._mcp_connection_pool) == 0


@pytest.mark.asyncio
async def test_stop_all_adapters_handles_errors():
    reset_globals()
    mock_adapter = AsyncMock()
    mcp_handler._active_mcp_adapters["id1"] = mock_adapter

    async def raise_error(adapter):
        raise Exception("stop failed")

    with patch(
        "src.services.tools.mcp_handler.stop_mcp_adapter", side_effect=raise_error
    ):
        await mcp_handler.stop_all_adapters()

    # Should complete without raising despite error


@pytest.mark.asyncio
async def test_stop_all_adapters_pooled_adapter_error():
    reset_globals()
    mock_adapter = MagicMock()
    mcp_handler._mcp_connection_pool["key1"] = mock_adapter

    async def raise_error(adapter):
        raise Exception("pool stop failed")

    with patch(
        "src.services.tools.mcp_handler.stop_mcp_adapter", side_effect=raise_error
    ):
        await mcp_handler.stop_all_adapters()

    # Pool should be cleared even after error
    assert len(mcp_handler._mcp_connection_pool) == 0


# ─── stop_mcp_adapter ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stop_mcp_adapter_none():
    await mcp_handler.stop_mcp_adapter(None)  # Should not raise


@pytest.mark.asyncio
async def test_stop_mcp_adapter_async_stop():
    adapter = MagicMock()
    adapter.stop = AsyncMock()
    await mcp_handler.stop_mcp_adapter(adapter)
    adapter.stop.assert_called_once()


@pytest.mark.asyncio
async def test_stop_mcp_adapter_async_close():
    adapter = MagicMock(spec=["close"])
    adapter.close = AsyncMock()
    await mcp_handler.stop_mcp_adapter(adapter)
    adapter.close.assert_called_once()


@pytest.mark.asyncio
async def test_stop_mcp_adapter_with_connections():
    adapter = MagicMock()
    adapter.stop = AsyncMock()
    conn1 = MagicMock()
    adapter._connections = [conn1]
    await mcp_handler.stop_mcp_adapter(adapter)
    conn1.close.assert_called_once()


@pytest.mark.asyncio
async def test_stop_mcp_adapter_connection_close_error():
    adapter = MagicMock()
    adapter.stop = AsyncMock()
    conn1 = MagicMock()
    conn1.close.side_effect = Exception("close error")
    adapter._connections = [conn1]
    await mcp_handler.stop_mcp_adapter(adapter)  # Should not raise


@pytest.mark.asyncio
async def test_stop_mcp_adapter_stop_exception():
    adapter = MagicMock()
    adapter.stop = AsyncMock(side_effect=Exception("stop error"))
    await mcp_handler.stop_mcp_adapter(adapter)  # Should not raise


# ─── create_kasal_tool_from_mcp ──────────────────────────────────────────────


def test_create_kasal_tool_from_mcp_with_properties():
    mcp_tool_dict = {
        "name": "test_tool",
        "description": "A test tool",
        "inputSchema": {
            "properties": {
                "param1": {"description": "First param", "type": "string"},
            },
            "required": ["param1"],
        },
    }

    mock_tool = MagicMock()
    mock_tool.name = "test_tool"
    mock_tool.description = "A test tool"
    mock_tool.input_schema = {
        "properties": {
            "param1": {"description": "First param"},
        },
        "required": ["param1"],
    }

    mock_module = MagicMock()
    mock_module.MCPTool = MagicMock(return_value=mock_tool)

    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        result = mcp_handler.create_kasal_tool_from_mcp(mcp_tool_dict)

    assert result is not None


def test_create_kasal_tool_from_mcp_empty_schema():
    mcp_tool_dict = {
        "name": "simple_tool",
        "description": "Simple tool",
    }

    mock_tool = MagicMock()
    mock_tool.name = "simple_tool"
    mock_tool.description = "Simple tool"
    mock_tool.input_schema = {}

    mock_module = MagicMock()
    mock_module.MCPTool = MagicMock(return_value=mock_tool)

    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        result = mcp_handler.create_kasal_tool_from_mcp(mcp_tool_dict)

    assert result is not None


def test_create_kasal_tool_from_mcp_optional_fields():
    """Test with optional fields (not in required)."""
    mcp_tool_dict = {"name": "opt_tool", "description": "Optional"}

    mock_tool = MagicMock()
    mock_tool.name = "opt_tool"
    mock_tool.description = "Optional"
    mock_tool.input_schema = {
        "properties": {
            "opt_param": {"description": "Optional param"},
        },
        "required": [],
    }

    mock_module = MagicMock()
    mock_module.MCPTool = MagicMock(return_value=mock_tool)

    with patch.dict(sys.modules, {"src.services.tools.mcp_adapter": mock_module}):
        result = mcp_handler.create_kasal_tool_from_mcp(mcp_tool_dict)

    assert result is not None
