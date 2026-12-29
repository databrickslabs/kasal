"""MCPService.test_connection over streamable HTTP, per auth method."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.schemas.mcp import MCPTestConnectionRequest
from src.services.mcp.mcp_client.service import MCPService

from .support import mock_auth_context, mock_mcp_session


@pytest.mark.asyncio
async def test_streamable_connection_success():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp", api_key="tok", server_type="streamable"
    )

    mock_session = mock_mcp_session(tool_count=3)

    with (
        patch("src.services.mcp.mcp_client.service.streamablehttp_client", create=True),
        patch("src.services.mcp.mcp_client.service.ClientSession", create=True),
    ):
        # Patch the inline imports used by the method

        mock_connect_cm = AsyncMock()
        mock_connect_cm.__aenter__.return_value = (Mock(), Mock(), None)
        mock_cs_cm = AsyncMock()
        mock_cs_cm.__aenter__.return_value = mock_session

        with patch.dict("sys.modules", {}):
            with patch("mcp.client.streamable_http.streamablehttp_client") as real_mock:
                with patch("mcp.ClientSession") as real_cs:
                    real_mock.return_value.__aenter__.return_value = (
                        Mock(),
                        Mock(),
                        None,
                    )
                    real_cs.return_value.__aenter__.return_value = mock_session

                    res = await svc._test_streamable_connection(req)

    assert res.success is True
    assert "3 tools" in res.message


@pytest.mark.asyncio
async def test_streamable_connection_failure():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp", api_key="tok", server_type="streamable"
    )

    with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
        mock_connect.side_effect = ConnectionError("Connection refused")
        res = await svc._test_streamable_connection(req)

    assert res.success is False
    assert "refused" in res.message.lower()


@pytest.mark.asyncio
async def test_streamable_connection_auth_failure():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp", api_key="bad", server_type="streamable"
    )

    with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
        mock_connect.side_effect = Exception("HTTP 401 Unauthorized")
        res = await svc._test_streamable_connection(req)

    assert res.success is False
    assert "Authentication failed" in res.message


@pytest.mark.asyncio
async def test_streamable_connection_spn_auth_success():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp",
        api_key="",
        server_type="streamable",
        auth_type="databricks_spn",
    )

    mock_session = mock_mcp_session(tool_count=2)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = mock_auth_context()
        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_streamable_connection(req)

    assert res.success is True
    assert "2 tools" in res.message


@pytest.mark.asyncio
async def test_streamable_connection_spn_auth_fails():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp",
        api_key="",
        server_type="streamable",
        auth_type="databricks_spn",
    )

    mock_session = mock_mcp_session(tool_count=0)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = None
        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_streamable_connection(req)

    assert res.success is True  # Still connects, just no auth headers


@pytest.mark.asyncio
async def test_streamable_connection_spn_auth_exception():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp",
        api_key="",
        server_type="streamable",
        auth_type="databricks_spn",
    )

    mock_session = mock_mcp_session(tool_count=1)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.side_effect = RuntimeError("import error")
        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_streamable_connection(req)

    assert res.success is True


@pytest.mark.asyncio
async def test_streamable_connection_timeout():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp",
        api_key="tok",
        server_type="streamable",
        timeout_seconds=5,
    )

    with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
        mock_connect.side_effect = Exception("connection timeout exceeded")
        res = await svc._test_streamable_connection(req)

    assert res.success is False
    assert "timed out" in res.message.lower()


@pytest.mark.asyncio
async def test_streamable_connection_generic_error():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp", api_key="tok", server_type="streamable"
    )

    with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
        mock_connect.side_effect = Exception("some weird MCP error")
        res = await svc._test_streamable_connection(req)

    assert res.success is False
    assert "some weird MCP error" in res.message


@pytest.mark.asyncio
async def test_streamable_connection_obo_auth_success():
    """Test that auth_type 'databricks_obo' triggers get_auth_context (tuple check)."""
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp",
        api_key="",
        server_type="streamable",
        auth_type="databricks_obo",
    )

    mock_session = mock_mcp_session(tool_count=4)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = mock_auth_context(
            token="obo-token", auth_method="on_behalf_of"
        )
        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_streamable_connection(req)

    assert res.success is True
    assert "4 tools" in res.message
    mock_auth.assert_awaited_once_with(user_token=None)


@pytest.mark.asyncio
async def test_streamable_connection_auth_context_returns_none():
    """Test the else branch where get_auth_context returns None (no auth available)."""
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp",
        api_key="",
        server_type="streamable",
        auth_type="databricks_obo",
    )

    mock_session = mock_mcp_session(tool_count=1)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = None
        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_streamable_connection(req)

    assert res.success is True
    mock_auth.assert_awaited_once_with(user_token=None)
