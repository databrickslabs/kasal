"""Regression tests for two MCPAdapter bugs fixed while splitting discovery.

* ``max_retries: 0`` made ``execute_tool`` attempt nothing and then fail with
  "exceptions must derive from BaseException" (it raised ``None``).
* Discovery retried as the service principal sent no User-Agent, so those
  Databricks calls were missing from Kasal's MCP telemetry.
"""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.config.settings import settings
from src.services.tools.mcp_adapter import MCPAdapter

MCP_UA = f"kasal_mcp/{settings.VERSION}"


def _adapter(**overrides):
    params = {
        "url": "https://example.com/api/2.0/mcp/external/test",
        "timeout_seconds": 5,
        "max_retries": 3,
        "rate_limit": 0,
        "headers": {"Authorization": "Bearer obo-token"},
        "auth_type": "databricks_spn",
    }
    params.update(overrides)
    return MCPAdapter(params)


@pytest.mark.asyncio
async def test_zero_max_retries_still_makes_one_call():
    adapter = _adapter(max_retries=0)
    expected = Mock()
    with patch.object(
        adapter, "_execute_with_transport", new=AsyncMock(return_value=expected)
    ) as execute:
        assert await adapter.execute_tool("tool", {}) is expected
    execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_zero_max_retries_surfaces_the_real_error():
    adapter = _adapter(max_retries=0)
    with patch.object(
        adapter,
        "_execute_with_transport",
        new=AsyncMock(side_effect=ConnectionError("refused")),
    ):
        with pytest.raises(ConnectionError, match="refused"):
            await adapter.execute_tool("tool", {})


@pytest.mark.asyncio
async def test_transient_errors_retry_then_reraise_the_last_one():
    adapter = _adapter(max_retries=2)
    failures = [ConnectionError("first"), ConnectionError("second")]
    with (
        patch.object(
            adapter, "_execute_with_transport", new=AsyncMock(side_effect=failures)
        ) as execute,
        patch("asyncio.sleep", new=AsyncMock()),
    ):
        with pytest.raises(ConnectionError, match="second"):
            await adapter.execute_tool("tool", {})
    assert execute.await_count == 2


def _http_403():
    exc = Exception("Client error '403 Forbidden'")
    exc.response = Mock(status_code=403)
    return exc


@pytest.mark.asyncio
async def test_spn_fallback_discovery_sends_the_kasal_user_agent():
    adapter = _adapter()
    tools = [{"name": "t", "description": "d", "mcp_tool": Mock(), "input_schema": {}}]
    with (
        patch.object(
            adapter,
            "_discover_via_streamable_http",
            new=AsyncMock(side_effect=[_http_403(), tools]),
        ) as streamable,
        patch.object(
            adapter, "_discover_via_sse", new=AsyncMock(side_effect=_http_403())
        ),
        patch.object(
            adapter,
            "_get_spn_fallback_headers",
            new=AsyncMock(return_value={"Authorization": "Bearer spn-token"}),
        ),
    ):
        assert (
            await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer obo-token"}
            )
            == tools
        )

    spn_headers = streamable.await_args_list[1].args[0]
    assert spn_headers == {"Authorization": "Bearer spn-token", "User-Agent": MCP_UA}
    # Tool calls rebuild their own headers from the saved credential.
    assert adapter._spn_fallback_headers == {"Authorization": "Bearer spn-token"}
