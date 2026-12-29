"""MCPService.test_connection over SSE, per auth method."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.schemas.mcp import MCPTestConnectionRequest
from src.services.mcp.mcp_client.service import MCPService
from src.utils.auth_store import AuthStoreNotRegistered

from .support import mock_auth_context, mock_mcp_session


@pytest.mark.asyncio
async def test_sse_connection_success():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse", api_key="tok", server_type="sse"
    )

    mock_session = mock_mcp_session(tool_count=5)

    with patch("mcp.client.sse.sse_client") as mock_connect:
        with patch("mcp.ClientSession") as mock_cs:
            mock_connect.return_value.__aenter__.return_value = (Mock(), Mock())
            mock_cs.return_value.__aenter__.return_value = mock_session

            res = await svc._test_sse_connection(req)

    assert res.success is True
    assert "5 tools" in res.message


@pytest.mark.asyncio
async def test_sse_connection_failure():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse", api_key="tok", server_type="sse"
    )

    with patch("mcp.client.sse.sse_client") as mock_connect:
        mock_connect.side_effect = OSError("Connection refused")
        res = await svc._test_sse_connection(req)

    assert res.success is False
    assert "refused" in res.message.lower()


@pytest.mark.asyncio
async def test_sse_connection_spn_auth_success():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="",
        server_type="sse",
        auth_type="databricks_spn",
    )

    mock_session = mock_mcp_session(tool_count=4)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = mock_auth_context()
        with patch("mcp.client.sse.sse_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (Mock(), Mock())
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_sse_connection(req)

    assert res.success is True
    assert "4 tools" in res.message
    # The workspace credential was sent.
    sent = mock_connect.call_args.kwargs["headers"]
    assert sent["Authorization"] == "Bearer spn-token"


@pytest.mark.asyncio
async def test_sse_connection_spn_auth_fails():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="",
        server_type="sse",
        auth_type="databricks_spn",
    )

    mock_session = mock_mcp_session(tool_count=0)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = None
        with patch("mcp.client.sse.sse_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (Mock(), Mock())
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_sse_connection(req)

    assert res.success is True


@pytest.mark.asyncio
async def test_sse_connection_with_no_auth_store_fails_closed():
    """get_auth_context's one error propagates: a process that never registered
    the auth store must not test the server as if no credential existed."""
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="",
        server_type="sse",
        auth_type="databricks_spn",
    )

    with patch(
        "src.utils.databricks_auth.get_auth_context",
        new_callable=AsyncMock,
        side_effect=AuthStoreNotRegistered("not registered"),
    ):
        with patch("mcp.client.sse.sse_client") as mock_connect:
            with pytest.raises(AuthStoreNotRegistered):
                await svc._test_sse_connection(req)

    mock_connect.assert_not_called()


@pytest.mark.asyncio
async def test_sse_connection_auth_failure():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse", api_key="bad", server_type="sse"
    )

    with patch("mcp.client.sse.sse_client") as mock_connect:
        mock_connect.side_effect = Exception("HTTP 401 Unauthorized")
        res = await svc._test_sse_connection(req)

    assert res.success is False
    assert "Authentication failed" in res.message


@pytest.mark.asyncio
async def test_sse_connection_timeout():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="tok",
        server_type="sse",
        timeout_seconds=5,
    )

    with patch("mcp.client.sse.sse_client") as mock_connect:
        mock_connect.side_effect = Exception("connection timeout exceeded")
        res = await svc._test_sse_connection(req)

    assert res.success is False
    assert "timed out" in res.message.lower()


@pytest.mark.asyncio
async def test_sse_connection_generic_error():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse", api_key="tok", server_type="sse"
    )

    with patch("mcp.client.sse.sse_client") as mock_connect:
        mock_connect.side_effect = Exception("unexpected MCP error")
        res = await svc._test_sse_connection(req)

    assert res.success is False
    assert "unexpected MCP error" in res.message


@pytest.mark.asyncio
async def test_sse_connection_obo_auth_success():
    """Test that auth_type 'databricks_obo' triggers get_auth_context (tuple check)."""
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="",
        server_type="sse",
        auth_type="databricks_obo",
    )

    mock_session = mock_mcp_session(tool_count=3)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = mock_auth_context(
            token="obo-token", auth_method="on_behalf_of"
        )
        with patch("mcp.client.sse.sse_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (Mock(), Mock())
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_sse_connection(req)

    assert res.success is True
    assert "3 tools" in res.message
    # The workspace credential was sent.
    sent = mock_connect.call_args.kwargs["headers"]
    assert sent["Authorization"] == "Bearer obo-token"
    mock_auth.assert_awaited_once_with(user_token=None)


@pytest.mark.asyncio
async def test_sse_connection_auth_context_returns_none():
    """Test the else branch where get_auth_context returns None (no auth available)."""
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="",
        server_type="sse",
        auth_type="databricks_obo",
    )

    mock_session = mock_mcp_session(tool_count=1)

    with patch(
        "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
    ) as mock_auth:
        mock_auth.return_value = None
        with patch("mcp.client.sse.sse_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (Mock(), Mock())
                mock_cs.return_value.__aenter__.return_value = mock_session
                res = await svc._test_sse_connection(req)

    assert res.success is True
    mock_auth.assert_awaited_once_with(user_token=None)


@pytest.mark.asyncio
async def test_a_server_that_never_answers_is_cut_at_the_timeout():
    """The test's timeout bounds the whole test, not only the HTTP calls: a
    server that accepts the connection but never answers initialize used to
    hold it open (up to the SSE read timeout)."""
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/sse",
        api_key="tok",
        server_type="sse",
        timeout_seconds=1,
    )
    session = mock_mcp_session(tool_count=1)

    async def never_answers():
        await asyncio.sleep(60)

    session.initialize = AsyncMock(side_effect=never_answers)

    with patch("mcp.client.sse.sse_client") as mock_connect:
        with patch("mcp.ClientSession") as mock_cs:
            mock_connect.return_value.__aenter__.return_value = (Mock(), Mock())
            mock_cs.return_value.__aenter__.return_value = session
            res = await svc._test_sse_connection(req)

    assert res.success is False
    assert res.message == "Connection timed out after 1 seconds"
