"""MCPAdapter: construction, connection, tool discovery and calls."""

import time
from typing import Any, Dict
from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.core.exceptions import MCPConnectionError
from src.services.tools.mcp_adapter import MCPAdapter

from .support import MCP_UA


class TestMCPAdapter:
    """Test suite for MCPAdapter."""

    @pytest.fixture
    def server_params(self) -> Dict[str, Any]:
        """Create test server parameters."""
        return {
            "url": "https://test.mcp.server/api/mcp/",
            "timeout_seconds": 30,
            "max_retries": 3,
            "rate_limit": 60,
            "headers": {"Authorization": "Bearer test-token"},
        }

    @pytest.fixture
    def mock_mcp_tool(self) -> Dict[str, Any]:
        """Create a mock MCP tool dictionary."""
        return {
            "name": "test_tool",
            "description": "A test tool",
            "mcp_tool": Mock(name="test_tool", description="A test tool"),
            "input_schema": {
                "properties": {
                    "input": {"type": "string", "description": "Test input"}
                },
                "required": ["input"],
            },
            "adapter": None,
        }

    def test_adapter_initialization(self, server_params):
        """Test MCPAdapter initialization."""
        adapter = MCPAdapter(server_params)

        assert adapter.server_url == server_params["url"]
        assert adapter.timeout_seconds == server_params["timeout_seconds"]
        assert adapter.max_retries == server_params["max_retries"]
        assert adapter.rate_limit == server_params["rate_limit"]
        assert adapter._tools == []
        assert adapter._initialized is False
        assert adapter.initialization_error is None

    @pytest.mark.asyncio
    async def test_initialize_success(self, server_params):
        """Test successful adapter initialization."""
        adapter = MCPAdapter(server_params)

        # Mock the authentication and discovery methods
        with patch.object(
            adapter, "_get_authentication_headers", new_callable=AsyncMock
        ) as mock_auth:
            with patch.object(
                adapter, "_discover_tools_with_mcp_client", new_callable=AsyncMock
            ) as mock_discover:
                mock_auth.return_value = {"Authorization": "Bearer token"}
                mock_discover.return_value = [
                    {"name": "tool1", "description": "Tool 1"},
                    {"name": "tool2", "description": "Tool 2"},
                ]

                await adapter.initialize()

                assert adapter._initialized is True
                assert len(adapter._tools) == 2
                mock_auth.assert_called_once()
                mock_discover.assert_called_once_with({"Authorization": "Bearer token"})

    @pytest.mark.asyncio
    async def test_initialize_no_auth_headers(self, server_params):
        """Test initialization when authentication fails sets MCPConnectionError."""
        adapter = MCPAdapter(server_params)

        with patch.object(
            adapter, "_get_authentication_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = None

            await adapter.initialize()

            assert adapter._initialized is True
            assert adapter._tools == []
            assert adapter.initialization_error is not None
            assert isinstance(adapter.initialization_error, MCPConnectionError)
            assert "authentication headers" in adapter.initialization_error.detail

    @pytest.mark.asyncio
    async def test_initialize_exception(self, server_params):
        """Test initialization handles exceptions gracefully and sets MCPConnectionError."""
        adapter = MCPAdapter(server_params)

        with patch.object(
            adapter, "_get_authentication_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.side_effect = Exception("Auth failed")

            await adapter.initialize()

            assert adapter._initialized is True
            assert adapter._tools == []
            assert adapter.initialization_error is not None
            assert isinstance(adapter.initialization_error, MCPConnectionError)
            assert "Auth failed" in adapter.initialization_error.detail

    @pytest.mark.asyncio
    async def test_discover_tools_with_mcp_client(self, server_params):
        """Test tool discovery using MCP client."""
        adapter = MCPAdapter(server_params)
        headers = {"Authorization": "Bearer token"}

        # Mock MCP client imports and behavior
        mock_tool = Mock()
        mock_tool.name = "test_tool"
        mock_tool.description = "Test tool description"
        mock_tool.inputSchema = {"type": "object"}

        mock_tools_result = Mock()
        mock_tools_result.tools = [mock_tool]

        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.list_tools = AsyncMock(return_value=mock_tools_result)

        mock_read_stream = Mock()
        mock_write_stream = Mock()

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_client_session:
                # Setup async context managers
                mock_connect.return_value.__aenter__.return_value = (
                    mock_read_stream,
                    mock_write_stream,
                    None,
                )
                mock_client_session.return_value.__aenter__.return_value = mock_session

                tools = await adapter._discover_tools_with_mcp_client(headers)

                assert len(tools) == 1
                assert tools[0]["name"] == "test_tool"
                assert tools[0]["description"] == "Test tool description"
                assert tools[0]["adapter"] == adapter

                mock_connect.assert_called_once_with(
                    adapter.server_url,
                    headers={"Authorization": "Bearer token", "User-Agent": MCP_UA},
                    timeout=30,
                )
                mock_session.initialize.assert_called_once()
                mock_session.list_tools.assert_called_once()

    @pytest.mark.asyncio
    async def test_discover_tools_no_tools_found(self, server_params):
        """Test tool discovery when no tools are found on either transport."""
        adapter = MCPAdapter(server_params)
        headers = {"Authorization": "Bearer token"}

        mock_tools_result = Mock()
        mock_tools_result.tools = None

        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.list_tools = AsyncMock(return_value=mock_tools_result)

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.client.sse.sse_client") as mock_sse:
                with patch("mcp.ClientSession") as mock_client_session:
                    mock_connect.return_value.__aenter__.return_value = (
                        Mock(),
                        Mock(),
                        None,
                    )
                    mock_sse.return_value.__aenter__.return_value = (Mock(), Mock())
                    mock_client_session.return_value.__aenter__.return_value = (
                        mock_session
                    )

                    tools = await adapter._discover_tools_with_mcp_client(headers)

                    assert tools == []

    @pytest.mark.asyncio
    async def test_discover_tools_exception(self, server_params):
        """Test tool discovery handles exceptions on both transports and sets MCPConnectionError."""
        adapter = MCPAdapter(server_params)
        headers = {"Authorization": "Bearer token"}

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.client.sse.sse_client") as mock_sse:
                mock_connect.side_effect = Exception("Connection failed")
                mock_sse.side_effect = Exception("SSE also failed")

                tools = await adapter._discover_tools_with_mcp_client(headers)

                assert tools == []
                assert adapter.initialization_error is not None
                assert isinstance(adapter.initialization_error, MCPConnectionError)
                assert "SSE also failed" in adapter.initialization_error.detail

    @pytest.mark.asyncio
    async def test_discover_tools_403_error(self, server_params):
        """Test that 403 Forbidden errors are captured as MCPConnectionError with HTTP status."""
        adapter = MCPAdapter(server_params)
        headers = {"Authorization": "Bearer token"}

        # Simulate httpx.HTTPStatusError with 403
        mock_response = Mock()
        mock_response.status_code = 403
        http_error = Exception("Client error '403 Forbidden'")
        http_error.response = mock_response

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.client.sse.sse_client") as mock_sse:
                mock_connect.side_effect = http_error
                mock_sse.side_effect = http_error

                tools = await adapter._discover_tools_with_mcp_client(headers)

                assert tools == []
                assert adapter.initialization_error is not None
                assert isinstance(adapter.initialization_error, MCPConnectionError)
                assert "403" in adapter.initialization_error.detail

    @pytest.mark.asyncio
    async def test_discover_tools_sse_fallback(self, server_params):
        """Test SSE fallback when streamable HTTP fails."""
        adapter = MCPAdapter(server_params)
        headers = {"Authorization": "Bearer token"}

        mock_tool = Mock()
        mock_tool.name = "sse_tool"
        mock_tool.description = "SSE discovered tool"
        mock_tool.inputSchema = {"type": "object"}

        mock_tools_result = Mock()
        mock_tools_result.tools = [mock_tool]

        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.list_tools = AsyncMock(return_value=mock_tools_result)

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.client.sse.sse_client") as mock_sse:
                with patch("mcp.ClientSession") as mock_client_session:
                    # Streamable HTTP fails
                    mock_connect.side_effect = Exception("Streamable HTTP failed")
                    # SSE succeeds
                    mock_sse.return_value.__aenter__.return_value = (Mock(), Mock())
                    mock_client_session.return_value.__aenter__.return_value = (
                        mock_session
                    )

                    tools = await adapter._discover_tools_with_mcp_client(headers)

                    assert len(tools) == 1
                    assert tools[0]["name"] == "sse_tool"
                    assert adapter._transport == "sse"

    @pytest.mark.asyncio
    async def test_execute_tool(self, server_params):
        """Test tool execution via streamable HTTP (default transport)."""
        adapter = MCPAdapter(server_params)

        tool_name = "test_tool"
        parameters = {"input": "test"}

        # Mock the result
        mock_result = Mock()
        mock_result.content = [Mock(text="Tool executed successfully")]

        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.call_tool = AsyncMock(return_value=mock_result)

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_client_session:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_client_session.return_value.__aenter__.return_value = mock_session

                result = await adapter.execute_tool(tool_name, parameters)

                assert result == mock_result
                mock_session.call_tool.assert_called_once_with(tool_name, parameters)

    @pytest.mark.asyncio
    async def test_execute_tool_sse_transport(self, server_params):
        """Test tool execution via SSE transport."""
        adapter = MCPAdapter(server_params)
        adapter._transport = "sse"

        tool_name = "test_tool"
        parameters = {"input": "test"}

        mock_result = Mock()
        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.call_tool = AsyncMock(return_value=mock_result)

        with patch("mcp.client.sse.sse_client") as mock_sse:
            with patch("mcp.ClientSession") as mock_client_session:
                mock_sse.return_value.__aenter__.return_value = (Mock(), Mock())
                mock_client_session.return_value.__aenter__.return_value = mock_session

                result = await adapter.execute_tool(tool_name, parameters)

                assert result == mock_result
                mock_session.call_tool.assert_called_once_with(tool_name, parameters)

    @pytest.mark.asyncio
    async def test_execute_tool_no_auth(self):
        """Test tool execution without authentication."""
        server_params = {"url": "https://test.server/"}
        adapter = MCPAdapter(server_params)

        with patch.object(
            adapter, "_get_authentication_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = None

            with pytest.raises(ValueError, match="No authentication headers available"):
                await adapter.execute_tool("test_tool", {})

    @pytest.mark.asyncio
    async def test_get_authentication_headers_provided(self, server_params):
        """Test getting authentication headers when provided."""
        adapter = MCPAdapter(server_params)

        headers = await adapter._get_authentication_headers()

        assert headers == {"Authorization": "Bearer test-token"}

    @pytest.mark.asyncio
    async def test_get_authentication_headers_fallback(self):
        """Test getting authentication headers using fallback."""
        server_params = {"url": "https://test.server/"}
        adapter = MCPAdapter(server_params)

        with patch(
            "src.utils.databricks_auth.get_mcp_auth_headers", new_callable=AsyncMock
        ) as mock_get_auth:
            mock_get_auth.return_value = (
                {"Authorization": "Bearer fallback-token"},
                None,
            )

            headers = await adapter._get_authentication_headers()

            assert headers == {"Authorization": "Bearer fallback-token"}
            mock_get_auth.assert_called_once_with(
                adapter.server_url,
                user_token=None,
                api_key=None,
                include_sse_headers=False,
            )

    @pytest.mark.asyncio
    async def test_get_authentication_headers_fallback_error(self):
        """Test getting authentication headers when fallback fails."""
        server_params = {"url": "https://test.server/"}
        adapter = MCPAdapter(server_params)

        with patch(
            "src.utils.databricks_auth.get_mcp_auth_headers", new_callable=AsyncMock
        ) as mock_get_auth:
            mock_get_auth.return_value = (None, "Auth failed")

            headers = await adapter._get_authentication_headers()

            assert headers is None

    def test_tools_property(self, server_params):
        """Test tools property."""
        adapter = MCPAdapter(server_params)

        # Initially empty
        assert adapter.tools == []

        # Set some tools
        adapter._tools = [{"name": "tool1"}, {"name": "tool2"}]
        assert len(adapter.tools) == 2

        # Test None case
        adapter._tools = None
        assert adapter.tools == []

    @pytest.mark.asyncio
    async def test_stop(self, server_params):
        """Test adapter stop method."""
        adapter = MCPAdapter(server_params)

        # Should not raise any exceptions
        await adapter.stop()

    @pytest.mark.asyncio
    async def test_close(self, server_params):
        """Test adapter close method."""
        adapter = MCPAdapter(server_params)

        with patch.object(adapter, "stop", new_callable=AsyncMock) as mock_stop:
            await adapter.close()
            mock_stop.assert_called_once()


class TestAdapterEdgeCases:
    """Cover remaining edge cases for 100% coverage."""

    @pytest.mark.asyncio
    async def test_rate_limit_popleft_after_wait(self):
        """Cover the popleft branch after asyncio.sleep in _wait_for_rate_limit."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "rate_limit": 1,
                "headers": {"Authorization": "Bearer tok"},
            }
        )

        now = time.monotonic()
        # One call at now-30s (inside window), at capacity
        adapter._call_timestamps.append(now - 30)

        async def fake_sleep(duration):
            # After sleeping, the timestamp should be >60s old
            # Simulate time passing by manipulating the deque
            adapter._call_timestamps[0] = time.monotonic() - 120

        with patch("asyncio.sleep", side_effect=fake_sleep):
            await adapter._wait_for_rate_limit()

        # The old timestamp should have been pruned after wait
        assert len(adapter._call_timestamps) == 0

    @pytest.mark.asyncio
    async def test_get_auth_headers_exception(self):
        """Cover exception handler in _get_authentication_headers."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
            }
        )

        with patch(
            "src.utils.databricks_auth.get_mcp_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.side_effect = RuntimeError("unexpected")
            result = await adapter._get_authentication_headers()

        assert result is None

    @pytest.mark.asyncio
    async def test_stop_exception_handled(self):
        """Cover exception handler in stop()."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
            }
        )

        # Patch logger.info to raise, triggering the except branch
        with patch("src.services.tools.mcp_adapter.logger") as mock_logger:
            mock_logger.info.side_effect = RuntimeError("log error")
            # Should not raise
            await adapter.stop()
            mock_logger.error.assert_called_once()


class TestAdapterInitSpnFallbackHeaders:
    """Test _spn_fallback_headers initialization."""

    def test_spn_fallback_headers_initialized_to_none(self):
        params = {"url": "https://example.com/mcp"}
        adapter = MCPAdapter(params)
        assert adapter._spn_fallback_headers is None

    def test_url_strip(self):
        """URL should be stripped of whitespace."""
        params = {"url": "  https://example.com/mcp  "}
        adapter = MCPAdapter(params)
        assert adapter.server_url == "https://example.com/mcp"
