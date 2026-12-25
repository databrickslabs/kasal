"""The Databricks MCP catalog: the servers a workspace offers for registration.

These build the option lists behind the chat's two-step "+" picker
(``/mcp/databricks/*`` in ``api/mcp_router.py``). The router owns the admin
gate, the caller's authentication and the error policy (every listing is
best-effort there); the functions here talk to the workspace with the headers
they are handed and shape what comes back into picker options.

Functions named ``append_*`` add to a list the caller owns, so the options
found before a failure survive it — the router catches the failure and still
returns what was collected.
"""

import logging
from typing import (
    TYPE_CHECKING,
    Dict,
    Iterable,
    List,
    Optional,
    Tuple,
    TypedDict,
    Union,
)

from src.services.mcp.mcp_client.databricks_presets import GENIE_ONE_PATH

if TYPE_CHECKING:
    import aiohttp

    from src.schemas.genie import GenieSpace

logger = logging.getLogger(__name__)

_TRUTHY_FLAGS = ("true", "1", "yes")

#: One picker option (``id``, ``kind``, ``name``, ``description``, and either
#: ``server_url`` or ``expandable``), returned to the UI as JSON.
McpOption = Dict[str, object]


class UcConnection(TypedDict, total=False):
    """The fields of a Unity Catalog connection the catalog reads."""

    name: str
    connection_type: str
    comment: Optional[str]
    options: Dict[str, str]


class UcMcpService(TypedDict, total=False):
    """The fields of a Unity Catalog MCP Service the catalog reads."""

    name: str
    comment: Optional[str]


class VectorSearchEndpoint(TypedDict, total=False):
    """The field of a vector search endpoint the catalog reads."""

    name: str


class VectorSearchIndex(TypedDict, total=False):
    """The field of a vector search index the catalog reads."""

    name: str


class UcFunction(TypedDict, total=False):
    """The fields of a Unity Catalog function the preview filters on."""

    name: str
    comment: Optional[str]


def mcp_service_parent(name: str) -> Optional[str]:
    """Return the schema parent for a three-part UC securable name."""
    parts = [part.strip() for part in str(name).split(".")]
    if len(parts) != 3 or not all(parts):
        return None
    return f"schemas/{parts[0]}.{parts[1]}"


# ---------------------------------------------------------------------------
# External MCP servers: UC HTTP connections flagged as MCP, and MCP Services
# ---------------------------------------------------------------------------


def _has_mcp_flag(conn_options: Dict[str, str]) -> bool:
    """Whether a connection's options mark it as an MCP connection."""
    return any(
        "mcp" in str(key).lower() and str(value).strip().lower() in _TRUTHY_FLAGS
        for key, value in conn_options.items()
    )


def _connection_option(conn: UcConnection, workspace_url: str) -> Optional[McpOption]:
    """The picker option for one UC connection, or None when it is not an MCP one."""
    if str(conn.get("connection_type", "")).upper() != "HTTP":
        return None
    name = str(conn.get("name", ""))
    if not name:
        return None
    # The MCP flag is an option on the HTTP connection ("Is MCP connection"
    # in the UI). Match any mcp-ish option key so naming variants
    # (is_mcp / is_mcp_connection) all register.
    # Databricks' system-managed AI-agent connections (system_ai_agent_*)
    # are deliberately NOT special-cased: the REST-backed ones (gmail,
    # calendar, drive, sharepoint) answer an MCP handshake with the
    # vendor's 404 ("Session terminated"), and even the MCP-backed ones
    # (slack/atlassian) are AgentBricks-internal — they stay out of the
    # picker. Per-user services like Gmail are exposed as dedicated Kasal
    # tools instead (see gmail_tool.py).
    if not _has_mcp_flag(conn.get("options") or {}):
        return None
    return {
        "id": f"external:{name}",
        "kind": "external",
        "name": name,
        "description": conn.get("comment"),
        "server_url": f"{workspace_url}/api/2.0/mcp/external/{name}",
    }


async def list_mcp_connection_options(
    workspace_url: str, headers: Dict[str, str]
) -> List[McpOption]:
    """The UC HTTP connections flagged as MCP connections, as picker options.

    The workspace proxies each at ``/api/2.0/mcp/external/{connection_name}``.
    A listing the caller may not read yields no options rather than an error.
    """
    import aiohttp

    url = f"{workspace_url}/api/2.1/unity-catalog/connections"
    connections: List[UcConnection] = []
    async with aiohttp.ClientSession() as http:
        async with http.get(url, headers=headers) as resp:
            if resp.status != 200:
                logger.warning(
                    "Could not list UC connections for external MCPs: HTTP %s",
                    resp.status,
                )
            else:
                connections = (await resp.json()).get("connections") or []

    options: List[McpOption] = []
    for conn in connections:
        option = _connection_option(conn, workspace_url)
        if option is not None:
            options.append(option)
    return options


async def _list_parent_mcp_services(
    http: "aiohttp.ClientSession", svc_root: str, headers: Dict[str, str], parent: str
) -> List[UcMcpService]:
    """Every MCP Service under one schema parent, following the page token."""
    services: List[UcMcpService] = []
    page_token: Optional[str] = None
    while True:
        params: Dict[str, Union[str, int]] = {"parent": parent, "max_results": 100}
        if page_token:
            params["page_token"] = page_token
        async with http.get(svc_root, headers=headers, params=params) as resp:
            if resp.status != 200:
                logger.warning(
                    "Could not list UC MCP Services for %s: HTTP %s",
                    parent,
                    resp.status,
                )
                break
            page = await resp.json()
        services.extend(page.get("mcp_services") or [])
        page_token = page.get("next_page_token")
        if not page_token:
            break
    return services


def _service_option(svc: UcMcpService, workspace_url: str) -> Optional[McpOption]:
    """The picker option for one UC MCP Service, or None for a built-in one."""
    # Responses have used both the full name and the resource-name form
    # ``mcp-services/{catalog}.{schema}.{name}``.
    full_name = str(svc.get("name", "")).split("/", 1)[-1]
    if not full_name or full_name.startswith("system."):
        return None
    return {
        "id": f"external:{full_name}",
        "kind": "external",
        "name": full_name,
        "description": svc.get("comment"),
        "server_url": f"{workspace_url}/ai-gateway/mcp-services/{full_name}",
    }


async def append_mcp_service_options(
    options: List[McpOption],
    workspace_url: str,
    headers: Dict[str, str],
    service_parents: Optional[List[str]],
) -> None:
    """Add the UC MCP Services under ``service_parents`` to ``options``.

    Unity Catalog MCP Services are schema-scoped securables. The list API
    requires ``parent=schemas/{catalog}.{schema}``; a parameterless request is
    rejected, which previously made this feature silently return no options.
    Call every known parent and follow each parent's pagination token. A
    service whose URL is already an option is not added twice.
    """
    import aiohttp

    seen_urls = {o["server_url"] for o in options}
    svc_root = f"{workspace_url}/api/2.1/unity-catalog/mcp-services"
    services: List[UcMcpService] = []
    async with aiohttp.ClientSession() as http:
        for parent in dict.fromkeys(service_parents or []):
            services.extend(
                await _list_parent_mcp_services(http, svc_root, headers, parent)
            )

    for svc in services:
        option = _service_option(svc, workspace_url)
        if option is None or option["server_url"] in seen_urls:
            continue
        seen_urls.add(option["server_url"])
        options.append(option)


# ---------------------------------------------------------------------------
# Managed MCP server types (step one of the picker)
# ---------------------------------------------------------------------------


def managed_mcp_types(workspace_url: str) -> List[McpOption]:
    """The workspace's managed MCP server TYPES, in picker order.

    Leaf types carry a ``server_url`` and are selectable directly; expandable
    types (``expandable: true``) are listed on drill-in.
    """
    return [
        {
            "id": "sql",
            "kind": "sql",
            "name": "Databricks SQL",
            "description": "Execute SQL against the workspace (managed MCP)",
            "server_url": f"{workspace_url}/api/2.0/mcp/sql",
            "expandable": False,
        },
        # Unity Catalog Functions — a two-step type like Genie/AI Search: the
        # managed server is schema-scoped (.../mcp/functions/{catalog}/{schema},
        # one server per schema, exposing all its functions), so drilling in
        # lists selectable catalog.schema pairs. system.ai and the workspace's
        # configured schema are pinned first on drill-in (see
        # function_schema_options).
        {
            "id": "functions",
            "kind": "functions",
            "name": "Unity Catalog Functions",
            "description": "Pick a catalog.schema",
            "expandable": True,
        },
        # Genie One — the workspace-wide Genie MCP (no space id): one endpoint
        # that reaches every Genie space the caller can see, so it is directly
        # selectable, unlike the per-space servers listed on drill-in below.
        # Registered at the GA Unity Gateway service system.ai.genie_one_mcp;
        # the Beta /api/2.0/mcp/genie is retired on 2026-10-31 and rows still
        # pointing there are re-pointed by the startup self-heal. id, kind and
        # name are unchanged, so the registered row keeps its name.
        {
            "id": "genie-one",
            "kind": "genie",
            "name": "Genie One",
            "description": "Ask across all your Genie spaces (workspace-wide)",
            "server_url": f"{workspace_url}{GENIE_ONE_PATH}",
            "expandable": False,
            # No tool-convention config here: the catalog names Databricks
            # PRODUCTS only. The start+poll follow convention is supplied
            # at tool-creation time from the managed-URL presets
            # (services/mcp/mcp_client/databricks_presets via
            # mcp_integration._follow_config_for); a server's own
            # additional_config, when declared, overrides it.
        },
        # Two-step types — instances are listed on drill-in.
        {
            "id": "genie",
            "kind": "genie",
            "name": "Genie",
            "description": "Pick a Genie space",
            "expandable": True,
        },
        {
            "id": "ai-search",
            "kind": "ai-search",
            "name": "AI Search",
            "description": "Pick an AI Search index",
            "expandable": True,
        },
    ]


# ---------------------------------------------------------------------------
# Drill-in steps: Genie spaces, UC Functions schemas, AI Search indexes
# ---------------------------------------------------------------------------


def genie_space_option(workspace_url: str, space: "GenieSpace") -> McpOption:
    """One Genie space as a selectable MCP server."""
    return {
        "id": f"genie:{space.id}",
        "kind": "genie",
        "name": space.name,
        "description": space.description,
        "server_url": f"{workspace_url}/api/2.0/mcp/genie/{space.id}",
        # Follow convention comes from the managed-URL presets at
        # tool-creation time, not from the catalog.
    }


def functions_mcp_option(workspace_url: str, catalog: str, schema: str) -> McpOption:
    """One selectable UC Functions managed-MCP server for a catalog.schema.

    The managed server is schema-scoped — it exposes every function in the
    schema; there is no per-function URL. The id mirrors the value the first
    step used for these leaves so an already-registered server still matches.
    """
    return {
        "id": f"functions:{catalog}.{schema}",
        "kind": "functions",
        "name": f"Unity Catalog Functions ({catalog}.{schema})",
        "description": None,
        "server_url": f"{workspace_url}/api/2.0/mcp/functions/{catalog}/{schema}",
    }


def function_schema_options(
    workspace_url: str, pairs: Iterable[Tuple[str, str]], search: Optional[str]
) -> List[McpOption]:
    """The UC Functions servers for ``pairs``, first occurrence wins, filtered.

    ``search`` matches the ``catalog.schema`` label, case-insensitively.
    """
    seen: set[Tuple[str, str]] = set()
    ordered: List[Tuple[str, str]] = []
    for pair in pairs:
        if pair in seen:
            continue
        seen.add(pair)
        ordered.append(pair)

    query = (search or "").strip().lower()
    return [
        functions_mcp_option(workspace_url, c, s)
        for (c, s) in ordered
        if not query or query in f"{c}.{s}".lower()
    ]


def filter_functions(
    functions: List[UcFunction], search: Optional[str]
) -> List[UcFunction]:
    """The functions whose name or comment contains ``search`` (all when empty)."""
    query = (search or "").strip().lower()
    if not query:
        return functions
    return [
        f
        for f in functions
        if query in str(f.get("name", "")).lower()
        or query in str(f.get("comment") or "").lower()
    ]


def _index_option(
    index: VectorSearchIndex, workspace_url: str, endpoint_name: str
) -> Optional[McpOption]:
    """One vector search index as an MCP server, or None if not three-part."""
    full_name = str(index.get("name", ""))
    parts = full_name.split(".")
    if len(parts) != 3:
        return None
    catalog, schema, index_name = parts
    return {
        "id": f"ai-search:{full_name}",
        "kind": "ai-search",
        "name": full_name,
        "description": f"Endpoint: {endpoint_name}",
        "server_url": (
            f"{workspace_url}/api/2.0/mcp/ai-search/" f"{catalog}/{schema}/{index_name}"
        ),
    }


async def _list_endpoint_indexes(
    http: "aiohttp.ClientSession",
    workspace_url: str,
    headers: Dict[str, str],
    endpoint_name: str,
) -> List[VectorSearchIndex]:
    """The indexes on one vector search endpoint; none if it cannot be read."""
    async with http.get(
        f"{workspace_url}/api/2.0/vector-search/indexes",
        headers=headers,
        params={"endpoint_name": endpoint_name},
    ) as resp:
        if resp.status != 200:
            return []
        indexes: List[VectorSearchIndex] = (await resp.json()).get(
            "vector_indexes"
        ) or []
        return indexes


async def append_ai_search_options(
    options: List[McpOption], workspace_url: str, headers: Dict[str, str]
) -> None:
    """Add the workspace's vector search indexes to ``options``.

    Each becomes an MCP server at
    ``/api/2.0/mcp/ai-search/{catalog}/{schema}/{index}``. When the endpoints
    cannot be listed nothing is added.
    """
    import aiohttp

    async with aiohttp.ClientSession() as http:
        async with http.get(
            f"{workspace_url}/api/2.0/vector-search/endpoints", headers=headers
        ) as resp:
            if resp.status != 200:
                logger.warning(
                    "Could not list vector search endpoints: HTTP %s", resp.status
                )
                return
            endpoints: List[VectorSearchEndpoint] = (await resp.json()).get(
                "endpoints"
            ) or []

        for endpoint in endpoints:
            endpoint_name = endpoint.get("name")
            if not endpoint_name:
                continue
            indexes = await _list_endpoint_indexes(
                http, workspace_url, headers, endpoint_name
            )
            for index in indexes:
                option = _index_option(index, workspace_url, endpoint_name)
                if option is not None:
                    options.append(option)
