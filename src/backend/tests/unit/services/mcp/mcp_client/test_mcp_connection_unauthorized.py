"""A connection test that fails with "Unauthorized" reports an auth failure.

The check read ``"Unauthorized" in error_msg.lower()``: a capitalised word looked
for in a lower-cased string, which can never match. Only errors that also carried
a 401 or 403 got the "check your API key" answer; a server that said just
"Unauthorized" was reported as a generic "Error testing connection".
"""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.schemas.mcp import MCPTestConnectionRequest
from src.services.mcp.mcp_client.service import MCPService

AUTH_FAILED = "Authentication failed - please check your API key"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("server_type", "client", "test_method"),
    [
        ("sse", "mcp.client.sse.sse_client", "_test_sse_connection"),
        (
            "streamable",
            "mcp.client.streamable_http.streamablehttp_client",
            "_test_streamable_connection",
        ),
    ],
)
@pytest.mark.parametrize(
    "error", ["Unauthorized", "unauthorized: invalid bearer token"]
)
async def test_unauthorized_without_status_code_is_an_auth_failure(
    server_type, client, test_method, error
):
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp", api_key="tok", server_type=server_type
    )

    with patch(client, side_effect=RuntimeError(error)):
        res = await getattr(svc, test_method)(req)

    assert res.success is False
    assert res.message == AUTH_FAILED


@pytest.mark.asyncio
async def test_other_errors_keep_their_classification():
    svc = MCPService(session=SimpleNamespace())
    req = MCPTestConnectionRequest(
        server_url="https://example.com/mcp", api_key="tok", server_type="sse"
    )

    with patch("mcp.client.sse.sse_client", side_effect=RuntimeError("boom")):
        res = await svc._test_sse_connection(req)

    assert res.message == "Error testing connection: boom"
