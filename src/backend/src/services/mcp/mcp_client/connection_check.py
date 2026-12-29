"""The "Test connection" button: can Kasal reach this MCP server, and how many
tools does it offer?

Connects with the official MCP client over the transport the form names (SSE
or Streamable HTTP), lists the tools, and reports the outcome in words the
user can act on. ``MCPService.test_connection`` dispatches here.
"""

import asyncio
import logging
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, Optional, Union
from urllib.parse import urlparse

from src.core.exceptions import ForbiddenError
from src.schemas.mcp import MCPTestConnectionRequest, MCPTestConnectionResponse
from src.utils.auth_context import AuthContext

logger = logging.getLogger(__name__)

#: Auth types whose credential Kasal resolves itself (never typed into the form).
DATABRICKS_AUTH_TYPES = ("databricks_obo", "databricks_spn")


def _refuse_foreign_mcp_host(
    server_url: str, auth_context: Optional[AuthContext]
) -> Optional[MCPTestConnectionResponse]:
    """A failed test result if the workspace credential must not go to ``server_url``.

    Same rule as a run (``mcp_integration``): only the credential's own
    workspace host or a Databricks App of that workspace (audit V3-2).
    """
    if not auth_context or not getattr(auth_context, "token", None):
        return None
    from src.services.databricks.workspace.host_guard import (
        assert_mcp_credential_host,
    )

    try:
        assert_mcp_credential_host(server_url, auth_context.workspace_url)
    except ForbiddenError:
        return MCPTestConnectionResponse(
            success=False,
            message=(
                "Databricks authentication is only sent to this workspace's own "
                "host or its Databricks Apps; use an API key for this server"
            ),
        )
    return None


def root_error_message(exc: BaseException) -> str:
    """The message of the error that actually failed the connection test.

    The MCP clients run inside an anyio task group, so a failed connect surfaces
    as "unhandled errors in a TaskGroup (1 sub-exception)". That text tells the
    user nothing; the first leaf of the exception group is the real cause
    (refused connection, 404, TLS error, ...). Non-group errors pass through.
    """
    while isinstance(exc, BaseExceptionGroup) and exc.exceptions:
        exc = exc.exceptions[0]
    return str(exc) or type(exc).__name__


def _tool_count(tools_result: object) -> int:
    tools = getattr(tools_result, "tools", None)
    return len(tools) if tools else 0


async def _list_tools_over_sse(
    test_data: MCPTestConnectionRequest, headers: Optional[Dict[str, str]]
) -> int:
    """Connect with the official MCP SSE client; the number of tools it lists."""
    from mcp import ClientSession
    from mcp.client.sse import sse_client

    async with sse_client(
        test_data.server_url, headers=headers, timeout=test_data.timeout_seconds
    ) as (
        read_stream,
        write_stream,
    ):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            tool_count = _tool_count(await session.list_tools())
            logger.info("SSE connection test successful - found %d tools", tool_count)
            return tool_count


async def _list_tools_over_streamable_http(
    test_data: MCPTestConnectionRequest, headers: Optional[Dict[str, str]]
) -> int:
    """Connect with the official MCP Streamable HTTP client; the tools it lists."""
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    async with streamablehttp_client(
        test_data.server_url, headers=headers, timeout=test_data.timeout_seconds
    ) as (
        read_stream,
        write_stream,
        _,
    ):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            tool_count = _tool_count(await session.list_tools())
            logger.info(
                "Streamable HTTP connection test successful - found %d tools",
                tool_count,
            )
            return tool_count


def _sse_databricks_headers(token: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
    }


def _bearer_header(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@dataclass(frozen=True)
class Transport:
    """What differs between testing an SSE and a Streamable HTTP server."""

    label: str  # in the log lines and in the result message
    auth_label: str  # in the Databricks-auth log lines
    databricks_headers: Callable[[str], Dict[str, str]]
    #: ``(request, headers) -> tool count``; the request's ``timeout_seconds``
    #: is the client's HTTP timeout.
    list_tools: Callable[
        [MCPTestConnectionRequest, Optional[Dict[str, str]]], Awaitable[int]
    ]


SSE = Transport(
    label="SSE",
    auth_label="MCP test",
    databricks_headers=_sse_databricks_headers,
    list_tools=_list_tools_over_sse,
)
STREAMABLE_HTTP = Transport(
    label="Streamable HTTP",
    auth_label="MCP streamable test",
    databricks_headers=_bearer_header,
    list_tools=_list_tools_over_streamable_http,
)


def _https_refusal(
    test_data: MCPTestConnectionRequest,
) -> Optional[MCPTestConnectionResponse]:
    """Automatic Databricks credentials are only ever sent over HTTPS."""
    if (
        test_data.api_key
        or test_data.auth_type not in DATABRICKS_AUTH_TYPES
        or urlparse(test_data.server_url).scheme.lower() == "https"
    ):
        return None
    return MCPTestConnectionResponse(
        success=False,
        message="Automatic Databricks authentication requires HTTPS",
    )


def _failure_response(
    exc: Exception, error_msg: str, timeout_seconds: int
) -> MCPTestConnectionResponse:
    """What a failed connection test tells the user, by what the error says."""
    lowered = error_msg.lower()
    if "401" in error_msg or "403" in error_msg or "unauthorized" in lowered:
        message = "Authentication failed - please check your API key"
    elif "timeout" in lowered or isinstance(exc, asyncio.TimeoutError):
        message = f"Connection timed out after {timeout_seconds} seconds"
    elif "connect" in lowered or "refused" in lowered:
        message = f"Failed to connect: {error_msg}"
    else:
        message = f"Error testing connection: {error_msg}"
    return MCPTestConnectionResponse(success=False, message=message)


async def _databricks_headers(
    test_data: MCPTestConnectionRequest, transport: Transport
) -> Union[Dict[str, str], MCPTestConnectionResponse]:
    """The workspace credential's headers, a refusal to send it to this host,
    or no headers when there is no credential.

    ``get_auth_context`` returns None when no credential resolves; the one
    error it raises (``AuthStoreNotRegistered``) propagates: a process that
    never registered the auth store must not test as if no credential existed.
    """
    from src.utils.databricks_auth import get_auth_context

    # For SPN, skip OBO (user_token=None); for OBO, would pass user_token
    auth_context = await get_auth_context(user_token=None)
    refusal = _refuse_foreign_mcp_host(test_data.server_url, auth_context)
    if refusal:
        return refusal
    if not (auth_context and auth_context.token):
        logger.warning(
            "No Databricks auth context available for %s", transport.auth_label
        )
        return {}
    logger.debug(
        "Using %s authentication for %s",
        auth_context.auth_method,
        transport.auth_label,
    )
    return transport.databricks_headers(auth_context.token)


async def _connection_test_headers(
    test_data: MCPTestConnectionRequest, transport: Transport
) -> Union[Dict[str, str], MCPTestConnectionResponse]:
    """The test's request headers, or a refusal to send the credential."""
    if test_data.api_key:
        logger.debug("Added API key authentication to headers")
        return {"Authorization": f"Bearer {test_data.api_key}"}
    if test_data.auth_type in DATABRICKS_AUTH_TYPES:
        return await _databricks_headers(test_data, transport)
    return {}


async def run_connection_test(
    test_data: MCPTestConnectionRequest, transport: Transport
) -> MCPTestConnectionResponse:
    """Connect, list the server's tools, and report the outcome."""
    logger.info(
        "Starting %s connection test to: %s", transport.label, test_data.server_url
    )
    refusal = _https_refusal(test_data)
    if refusal:
        return refusal
    headers = await _connection_test_headers(test_data, transport)
    if isinstance(headers, MCPTestConnectionResponse):
        return headers

    try:
        # The client's timeout bounds each HTTP operation; this bounds the whole
        # test, so a server that accepts the connection but never answers
        # initialize cannot hold it open.
        async with asyncio.timeout(test_data.timeout_seconds):
            tool_count = await transport.list_tools(
                test_data, headers if headers else None
            )
    except Exception as e:
        # Whatever failed the connection is the answer to "does it connect?":
        # report it, with the traceback in the log.
        error_msg = root_error_message(e)
        logger.error(
            "%s connection test failed: %s: %s",
            transport.label,
            type(e).__name__,
            error_msg,
            exc_info=True,
        )
        return _failure_response(e, error_msg, test_data.timeout_seconds)
    return MCPTestConnectionResponse(
        success=True,
        message=f"Successfully connected to MCP {transport.label} server ({tool_count} tools available)",
    )
