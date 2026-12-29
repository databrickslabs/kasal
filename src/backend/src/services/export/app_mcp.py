"""The crew's MCP servers, rendered the way the exported app's ``agent.py`` reads them.

A Databricks-managed server is emitted host-relative and pinned to
streamable-http; the exported app gives it the app's Databricks identity. Anything
else is third-party: it keeps its absolute URL and needs its own
``<NAME>_MCP_TOKEN``.
"""

from typing import List, Mapping, Optional, Sequence

#: URL path prefixes of Databricks-managed MCP servers: the workspace MCP
#: endpoints and the Unity Gateway MCP services (Genie One's GA home among them).
DATABRICKS_MCP_PREFIXES = ("/api/2.0/mcp/", "/ai-gateway/mcp-services/")


def databricks_mcp_path(url: str) -> Optional[str]:
    """The host-relative path of a Databricks-managed MCP URL, else None.

    The exported app gives a relative URL the app's Databricks identity and an
    absolute one its own ``<NAME>_MCP_TOKEN`` (``agent_server/mcp_connect.py``).
    """
    for prefix in DATABRICKS_MCP_PREFIXES:
        if prefix in url:
            return prefix + url.split(prefix, 1)[1]
    return None


def _server_url(server: Mapping[str, object]) -> str:
    return str(server.get("server_url") or "")


def mcp_block(mcp_servers: Sequence[Mapping[str, object]]) -> str:
    """Emit (name, url, transport) tuples for the crew's MCP servers.

    The transport is explicit so the app's MCPServerAdapter connects
    correctly: Databricks-managed MCP is streamable-HTTP (the adapter would
    otherwise default to SSE and time out after ~30s); third-party servers
    keep their configured transport.
    """
    lines = []
    for server in mcp_servers or []:
        name = str(server.get("name", "mcp")).replace('"', "'")
        url = _server_url(server)
        managed_path = databricks_mcp_path(url)
        if managed_path:
            # Databricks-managed: keep the host-relative path; always HTTP.
            url = managed_path
            transport = "streamable-http"
        else:
            transport = (
                "streamable-http"
                if server.get("server_type") == "streamable"
                else "sse"
            )
        lines.append(f'    ("{name}", "{url}", "{transport}"),')
    return ("\n".join(lines) + "\n") if lines else ""


def mcp_env_key(name: str) -> str:
    """Env var a third-party MCP server reads its bearer from.

    Mirrors ``mcp_token_env`` in the app's ``agent_server/mcp_connect.py``.
    """
    slug = "".join(c if c.isalnum() else "_" for c in name.upper()).strip("_")
    return f"{slug}_MCP_TOKEN"


def mcp_token_keys(mcp_servers: Optional[Sequence[Mapping[str, object]]]) -> List[str]:
    """The token env vars the crew's third-party MCP servers need, in order."""
    return [
        mcp_env_key(str(server.get("name", "mcp")))
        for server in mcp_servers or []
        if not databricks_mcp_path(_server_url(server))
    ]
