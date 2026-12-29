"""Helpers for the MCP adapter (``tools/mcp_adapter.py``).

parameters  a tool call's arguments converted to its input schema's types
errors      reading a failure out of the ExceptionGroups the MCP SDK raises
throttle    the per-server concurrency gate and the calls-per-minute window
transport   one MCP session over streamable HTTP or SSE (discovery, a call)
"""

from src.services.tools.mcp_adapter_utils.parameters import coerce_to_schema

__all__ = ["coerce_to_schema"]
