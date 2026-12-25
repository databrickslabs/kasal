"""Pure helpers for the MCP adapter (``tools/mcp_adapter.py``).

parameters  a tool call's arguments converted to its input schema's types
"""

from src.services.tools.mcp_adapter_utils.parameters import coerce_to_schema

__all__ = ["coerce_to_schema"]
