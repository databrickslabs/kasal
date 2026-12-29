"""Connect the crew's MCP servers for one turn, each one independently.

``agent.py`` hands over the configured ``(name, url, transport)`` servers; this
module resolves the Databricks identity for the managed ones, builds each
server's connection params, drops disabled tools, and returns the tools keyed by
server. Connections are made with the raw ``mcp`` SDK (see
``agent_server.mcp_tools``) and held open by the caller's ExitStack for the
duration of the crew kickoff.
"""

import os
from contextlib import ExitStack
from typing import Dict, List, Sequence, Set, Tuple

from agent_server.mcp_tools import open_mcp_server
from agent_server.utils import get_user_workspace_client

#: One configured server: (name, url, transport). A relative url is
#: Databricks-managed; an absolute one is third-party.
MCPServer = Tuple[str, str, str]


def _bearer(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


def mcp_auth() -> Tuple[str, Dict[str, str]]:
    """Resolve (host, auth_headers) for Databricks-managed MCP servers.

    Uses ``get_user_workspace_client`` — the requesting user's OBO token when
    present, else the app's service principal (NOT a broken token=None client).
    ``config.authenticate()`` yields a valid Authorization header for any auth
    type (unlike ``config.token`` which is None for OAuth and would 401).
    """
    host = (
        getattr(get_user_workspace_client().config, "host", None)
        or os.environ.get("DATABRICKS_HOST", "")
    ).rstrip("/")
    try:
        db_headers = dict(get_user_workspace_client().config.authenticate() or {})
    except (OSError, ValueError):
        # The SDK's failure contract: DatabricksError is an IOError, and a
        # config it cannot resolve credentials for raises ValueError.
        db_headers = _bearer(os.environ.get("DATABRICKS_TOKEN", ""))
    return host, db_headers


def mcp_token_env(name: str) -> str:
    """Env var a third-party MCP server reads its bearer from.

    The exporter lists the same names in ``.env.example`` (``app_mcp.mcp_env_key``).
    """
    slug = "".join(c if c.isalnum() else "_" for c in name.upper()).strip("_")
    return f"{slug}_MCP_TOKEN"


def mcp_param(
    server: MCPServer, host: str, db_headers: Dict[str, str]
) -> Dict[str, object]:
    """Build the connection params for one MCP server.

    Transport MATTERS: Databricks-managed MCP is streamable-HTTP; without it the
    adapter falls back to SSE and times out. Databricks-managed servers (relative
    ``/api/2.0/mcp/...`` and ``/ai-gateway/mcp-services/...`` URLs) use the
    app's Databricks identity; third-party servers (absolute URLs) use their own
    ``<NAME>_MCP_TOKEN`` so the Databricks token is never sent off-platform.
    """
    name, url, transport = server
    if url.startswith("/"):
        return {
            "url": f"{host}{url}",
            "transport": transport,
            "headers": dict(db_headers),
        }
    headers = _bearer(os.environ.get(mcp_token_env(name), ""))
    return {"url": url, "transport": transport, "headers": headers}


def _reachable(servers: Sequence[MCPServer]) -> List[MCPServer]:
    """The servers this process can try to reach.

    Databricks-managed MCP uses RELATIVE urls and needs Databricks auth; that
    auth path hangs against a dummy host, so in local mode (LOCAL_LLM_BASE_URL
    set) those servers are skipped. Third-party servers (absolute urls, e.g. a
    local perplexity) need no Databricks identity and work locally.
    """
    if not os.environ.get("LOCAL_LLM_BASE_URL"):
        return list(servers)
    kept = []
    for name, url, transport in servers:
        if str(url).startswith("/"):
            print(f"MCP '{name}' is Databricks-managed; skipping in local mode.")
            continue
        kept.append((name, url, transport))
    return kept


def open_mcp_tools(
    stack: ExitStack, servers: Sequence[MCPServer], disabled: Set[str]
) -> Dict[str, List[object]]:
    """Connect each server INDEPENDENTLY and return its tools keyed by server name.

    A server the app can't reach or isn't authorized for is skipped with a log
    instead of taking down every other server's tools. ``disabled`` names tools
    to drop (see ``answer_settings.disabled_mcp_tools``).
    """
    servers = _reachable(servers)
    if not servers:
        return {}
    # Only authenticate to Databricks when a Databricks-managed server remains.
    if any(str(u).startswith("/") for _, u, _ in servers):
        host, db_headers = mcp_auth()
    else:
        host, db_headers = "", {}
    by_server: Dict[str, List[object]] = {}
    for server in servers:
        name = server[0]
        try:
            all_tools = open_mcp_server(
                stack, name, mcp_param(server, host, db_headers)
            )
        except (ConnectionError, TimeoutError) as exc:
            # What open_mcp_server raises when a server can't be reached, refuses
            # the handshake, or does not answer in time (MCPServerConnection).
            print(f"MCP '{name}' unavailable ({exc}); skipping that server.")
            continue
        server_tools = [t for t in all_tools if getattr(t, "name", "") not in disabled]
        by_server[name] = server_tools
        dropped = len(all_tools) - len(server_tools)
        note = f" ({dropped} disabled)" if dropped else ""
        print(f"MCP '{name}': {len(server_tools)} tool(s) available{note}")
    return by_server
