"""One MCP session over the transport a server speaks.

``MCPAdapter`` discovers tools over streamable HTTP, falls back to SSE, and
then makes every tool call over whichever one worked. This module opens those
sessions; deciding which transport and which credential to use stays with the
adapter.
"""

import asyncio
import logging
from typing import TYPE_CHECKING, Dict, List

from src.utils.telemetry import KasalProduct, get_user_agent

if TYPE_CHECKING:
    from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
    from mcp.shared.message import SessionMessage
    from mcp.types import CallToolResult

logger = logging.getLogger(__name__)


def client_headers(authorization: str) -> Dict[str, str]:
    """The headers every MCP request sends: the credential, and the User-Agent
    that identifies Kasal's MCP client in Databricks telemetry."""
    return {
        "Authorization": authorization,
        "User-Agent": get_user_agent(KasalProduct.MCP),
    }


class MCPTransportMixin:
    """Discovery and single tool calls over streamable HTTP or SSE.

    Every attempt runs under a hard deadline (``timeout_seconds``). The SDK's
    ``timeout`` only bounds the HTTP connect: a server that accepts the
    connection but never answers initialize/tools-list/call would otherwise
    hang crew preparation, or a tool call, until the user force-stops the run.
    """

    server_url: str
    timeout_seconds: float
    #: The transport discovery succeeded over: "streamable_http" or "sse".
    _transport: str
    #: Each discovered tool's input schema, by tool name.
    _tool_schemas: Dict[str, Dict[str, object]]

    async def _discover_via_streamable_http(
        self, clean_headers: Dict[str, str]
    ) -> List[Dict[str, object]]:
        """Discover tools using streamable HTTP transport."""
        from mcp.client.streamable_http import streamablehttp_client as connect

        async def _attempt() -> List[Dict[str, object]]:
            async with connect(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream, _):
                logger.info(
                    "Connected to MCP streamable HTTP endpoint for tool discovery"
                )
                return await self._list_tools_from_session(read_stream, write_stream)

        return await asyncio.wait_for(_attempt(), timeout=self.timeout_seconds)

    async def _discover_via_sse(
        self, clean_headers: Dict[str, str]
    ) -> List[Dict[str, object]]:
        """Discover tools using SSE transport (fallback)."""
        from mcp.client.sse import sse_client

        async def _attempt() -> List[Dict[str, object]]:
            async with sse_client(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream):
                logger.info("Connected to MCP SSE endpoint for tool discovery")
                return await self._list_tools_from_session(read_stream, write_stream)

        return await asyncio.wait_for(_attempt(), timeout=self.timeout_seconds)

    async def _list_tools_from_session(
        self,
        read_stream: "MemoryObjectReceiveStream[SessionMessage | Exception]",
        write_stream: "MemoryObjectSendStream[SessionMessage]",
    ) -> List[Dict[str, object]]:
        """List tools from an established MCP session, recording each schema."""
        from mcp import ClientSession

        tools_list: List[Dict[str, object]] = []
        async with ClientSession(read_stream, write_stream) as session:
            logger.info("Created MCP client session")
            await session.initialize()
            logger.info("MCP session initialized")

            tools_result = await session.list_tools()
            logger.info("Retrieved tools from MCP server")

            if not (hasattr(tools_result, "tools") and tools_result.tools):
                logger.warning("No tools found in MCP server response")
                return tools_list

            logger.info("Found %d tools", len(tools_result.tools))
            for mcp_tool in tools_result.tools:
                tools_list.append(
                    {
                        "name": mcp_tool.name,
                        "description": mcp_tool.description,
                        "mcp_tool": mcp_tool,
                        "input_schema": mcp_tool.inputSchema,
                        "adapter": self,
                    }
                )
                self._tool_schemas[mcp_tool.name] = mcp_tool.inputSchema
                logger.debug("Added tool: %s", mcp_tool.name)

        return tools_list

    async def _execute_with_transport_unbounded(
        self,
        tool_name: str,
        params: Dict[str, object],
        clean_headers: Dict[str, str],
    ) -> "CallToolResult":
        """One tool call over the transport discovery settled on (no deadline:
        the adapter's ``_execute_with_transport`` adds it)."""
        from mcp import ClientSession

        if self._transport == "sse":
            from mcp.client.sse import sse_client

            async with sse_client(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    logger.info(
                        "Executing MCP tool (SSE): %s with parameters: %s",
                        tool_name,
                        params,
                    )
                    result = await session.call_tool(tool_name, params)
                    logger.info("Tool %s executed successfully (SSE)", tool_name)
                    return result

        from mcp.client.streamable_http import streamablehttp_client as connect

        async with connect(
            self.server_url, headers=clean_headers, timeout=self.timeout_seconds
        ) as (read_stream, write_stream, _):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                logger.info(
                    "Executing MCP tool (streamable HTTP): %s with parameters: %s",
                    tool_name,
                    params,
                )
                result = await session.call_tool(tool_name, params)
                logger.info(
                    "Tool %s executed successfully (streamable HTTP)", tool_name
                )
                return result
