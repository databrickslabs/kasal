"""MCPAdapter's service-principal fallback headers: building, discovery and reuse."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.tools.mcp_adapter import MCPAdapter


class TestSPNFallbackHeaders:
    """Test suite for MCPAdapter._get_spn_fallback_headers async method."""

    @pytest.fixture
    def adapter_with_group(self) -> MCPAdapter:
        """Create an MCPAdapter with group_id in server_params."""
        return MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "headers": {"Authorization": "Bearer test-token"},
                "group_id": "test-group-123",
            }
        )

    @pytest.mark.asyncio
    async def test_returns_headers_when_valid_context(self, adapter_with_group):
        """Returns headers when get_auth_context returns valid context."""
        mock_auth_context = Mock()
        mock_auth_context.token = "spn-token-value"
        mock_auth_context.auth_method = "service_principal"

        with patch(
            "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth_context

            result = await adapter_with_group._get_spn_fallback_headers()

            assert result == {"Authorization": "Bearer spn-token-value"}
            mock_get_auth.assert_called_once_with(
                user_token=None, group_id="test-group-123"
            )

    @pytest.mark.asyncio
    async def test_returns_none_when_context_is_none(self, adapter_with_group):
        """Returns None when get_auth_context returns None."""
        with patch(
            "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
        ) as mock_get_auth:
            mock_get_auth.return_value = None

            result = await adapter_with_group._get_spn_fallback_headers()

            assert result is None
            mock_get_auth.assert_called_once_with(
                user_token=None, group_id="test-group-123"
            )

    @pytest.mark.asyncio
    async def test_returns_none_when_context_raises_exception(self, adapter_with_group):
        """Returns None when get_auth_context raises exception."""
        with patch(
            "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
        ) as mock_get_auth:
            mock_get_auth.side_effect = RuntimeError("auth service unavailable")

            result = await adapter_with_group._get_spn_fallback_headers()

            assert result is None


class TestSPNFallbackDiscovery:
    """Test SPN fallback during tool discovery when OBO is rejected."""

    @pytest.fixture
    def databricks_spn_params(self):
        return {
            "url": "https://example.com/api/2.0/mcp/external/test",
            "timeout_seconds": 30,
            "max_retries": 3,
            "rate_limit": 60,
            "headers": {"Authorization": "Bearer obo-token"},
            "auth_type": "databricks_spn",
        }

    def _make_403_error(self):
        """Create a mock 403 HTTP error wrapped in ExceptionGroup."""
        exc = Exception("Client error '403 Forbidden'")
        resp = Mock()
        resp.status_code = 403
        exc.response = resp
        return exc

    @pytest.mark.asyncio
    async def test_spn_fallback_streamable_http_success(self, databricks_spn_params):
        """OBO rejected → SPN fallback succeeds via streamable HTTP → headers saved."""
        adapter = MCPAdapter(databricks_spn_params)
        obo_error = self._make_403_error()
        spn_tools = [
            {
                "name": "tool1",
                "description": "desc",
                "mcp_tool": Mock(),
                "input_schema": {},
            }
        ]

        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
            patch.object(
                adapter, "_get_spn_fallback_headers", new_callable=AsyncMock
            ) as mock_spn,
        ):
            # First streamable HTTP fails with 403
            mock_sh.side_effect = [obo_error, spn_tools]
            # SSE also fails with 403
            mock_sse.side_effect = obo_error
            mock_spn.return_value = {"Authorization": "Bearer spn-token-abc"}

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer obo-token"}
            )

        assert len(result) == 1
        assert adapter._spn_fallback_headers == {
            "Authorization": "Bearer spn-token-abc"
        }
        assert adapter._transport == "streamable_http"

    @pytest.mark.asyncio
    async def test_spn_fallback_sse_success(self, databricks_spn_params):
        """OBO rejected → SPN streamable fails → SPN SSE succeeds → headers saved."""
        adapter = MCPAdapter(databricks_spn_params)
        obo_error = self._make_403_error()
        spn_tools = [
            {
                "name": "tool1",
                "description": "desc",
                "mcp_tool": Mock(),
                "input_schema": {},
            }
        ]

        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
            patch.object(
                adapter, "_get_spn_fallback_headers", new_callable=AsyncMock
            ) as mock_spn,
        ):
            mock_sh.side_effect = [obo_error, Exception("SPN streamable also fails")]
            mock_sse.side_effect = [obo_error, spn_tools]
            mock_spn.return_value = {"Authorization": "Bearer spn-token-xyz"}

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer obo-token"}
            )

        assert len(result) == 1
        assert adapter._spn_fallback_headers == {
            "Authorization": "Bearer spn-token-xyz"
        }
        assert adapter._transport == "sse"

    @pytest.mark.asyncio
    async def test_spn_fallback_no_credentials(self, databricks_spn_params):
        """OBO rejected → no SPN credentials available → returns empty, logs warning."""
        adapter = MCPAdapter(databricks_spn_params)
        obo_error = self._make_403_error()

        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
            patch.object(
                adapter, "_get_spn_fallback_headers", new_callable=AsyncMock
            ) as mock_spn,
        ):
            mock_sh.side_effect = obo_error
            mock_sse.side_effect = obo_error
            mock_spn.return_value = None

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer obo-token"}
            )

        assert result == []
        assert adapter._spn_fallback_headers is None
        assert adapter.initialization_error is not None

    @pytest.mark.asyncio
    async def test_spn_fallback_not_triggered_for_non_databricks_auth(self):
        """Non-Databricks auth type should NOT trigger SPN fallback."""
        params = {
            "url": "https://example.com/mcp",
            "timeout_seconds": 30,
            "max_retries": 3,
            "rate_limit": 60,
            "headers": {"Authorization": "Bearer api-key"},
            "auth_type": "api_key",
        }
        adapter = MCPAdapter(params)
        error_403 = self._make_403_error()

        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
            patch.object(
                adapter, "_get_spn_fallback_headers", new_callable=AsyncMock
            ) as mock_spn,
        ):
            mock_sh.side_effect = error_403
            mock_sse.side_effect = error_403

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer api-key"}
            )

        mock_spn.assert_not_called()
        assert result == []

    @pytest.mark.asyncio
    async def test_spn_fallback_both_transports_fail(self, databricks_spn_params):
        """OBO rejected → SPN obtained but both transports fail → returns empty."""
        adapter = MCPAdapter(databricks_spn_params)
        obo_error = self._make_403_error()
        spn_error = Exception("SPN also rejected")

        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
            patch.object(
                adapter, "_get_spn_fallback_headers", new_callable=AsyncMock
            ) as mock_spn,
        ):
            mock_sh.side_effect = [obo_error, spn_error]
            mock_sse.side_effect = [obo_error, spn_error]
            mock_spn.return_value = {"Authorization": "Bearer spn-tok"}

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer obo-token"}
            )

        assert result == []
        assert adapter._spn_fallback_headers is None

    @pytest.mark.asyncio
    async def test_spn_fallback_triggered_for_databricks_obo_auth(self):
        """auth_type=databricks_obo should also trigger SPN fallback."""
        params = {
            "url": "https://example.com/api/2.0/mcp/external/test",
            "timeout_seconds": 30,
            "max_retries": 3,
            "rate_limit": 60,
            "headers": {"Authorization": "Bearer obo-tok"},
            "auth_type": "databricks_obo",
        }
        adapter = MCPAdapter(params)
        obo_error = self._make_403_error()
        spn_tools = [
            {"name": "t1", "description": "d", "mcp_tool": Mock(), "input_schema": {}}
        ]

        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
            patch.object(
                adapter, "_get_spn_fallback_headers", new_callable=AsyncMock
            ) as mock_spn,
        ):
            mock_sh.side_effect = [obo_error, spn_tools]
            mock_sse.side_effect = obo_error
            mock_spn.return_value = {"Authorization": "Bearer spn-fallback"}

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer obo-tok"}
            )

        assert len(result) == 1
        mock_spn.assert_called_once()


class TestSPNHeadersReuse:
    """Test that SPN fallback headers are reused for tool execution."""

    @pytest.mark.asyncio
    async def test_get_auth_headers_uses_spn_fallback(self):
        """_get_authentication_headers should return SPN headers when set."""
        params = {
            "url": "https://example.com/api/2.0/mcp/external/test",
            "headers": {"Authorization": "Bearer obo-token"},
            "auth_type": "databricks_spn",
        }
        adapter = MCPAdapter(params)
        adapter._spn_fallback_headers = {"Authorization": "Bearer spn-saved"}

        headers = await adapter._get_authentication_headers()

        assert headers == {"Authorization": "Bearer spn-saved"}

    @pytest.mark.asyncio
    async def test_get_auth_headers_ignores_obo_when_spn_set(self):
        """When SPN fallback is set, original OBO headers should be bypassed."""
        params = {
            "url": "https://example.com/mcp",
            "headers": {"Authorization": "Bearer obo-token"},
            "auth_type": "databricks_spn",
        }
        adapter = MCPAdapter(params)
        adapter._spn_fallback_headers = {"Authorization": "Bearer spn-token"}

        headers = await adapter._get_authentication_headers()

        assert headers["Authorization"] == "Bearer spn-token"
        assert headers["Authorization"] != "Bearer obo-token"

    @pytest.mark.asyncio
    async def test_get_auth_headers_falls_through_when_no_spn(self):
        """When _spn_fallback_headers is None, use provided headers as before."""
        params = {
            "url": "https://example.com/mcp",
            "headers": {"Authorization": "Bearer normal-token"},
            "auth_type": "api_key",
        }
        adapter = MCPAdapter(params)
        assert adapter._spn_fallback_headers is None

        headers = await adapter._get_authentication_headers()

        assert headers["Authorization"] == "Bearer normal-token"

    @pytest.mark.asyncio
    async def test_execute_tool_uses_spn_headers(self):
        """execute_tool should use SPN headers for actual tool calls."""
        params = {
            "url": "https://example.com/api/2.0/mcp/external/test",
            "headers": {"Authorization": "Bearer obo-token"},
            "auth_type": "databricks_spn",
            "timeout_seconds": 30,
            "max_retries": 1,
            "rate_limit": 60,
        }
        adapter = MCPAdapter(params)
        adapter._transport = "streamable_http"
        adapter._spn_fallback_headers = {"Authorization": "Bearer spn-exec"}

        mock_result = Mock()
        with patch.object(
            adapter,
            "_execute_with_transport",
            new_callable=AsyncMock,
            return_value=mock_result,
        ) as mock_exec:
            await adapter.execute_tool("test_tool", {"query": "test"})

        # Verify the clean_headers passed to _execute_with_transport use SPN token
        call_args = mock_exec.call_args
        clean_headers = call_args[0][2]  # third positional arg
        assert clean_headers["Authorization"] == "Bearer spn-exec"
