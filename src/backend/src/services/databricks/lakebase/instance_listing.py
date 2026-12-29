"""One page of Lakebase instances: provisioned instances and autoscaling projects.

``LakebaseService.list_instances`` checks that Lakebase is available and builds
the workspace client; this module does the REST calls and the paging. Both
backends are best-effort: a failing backend is logged and lists nothing, so the
other one still shows.
"""

import logging
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Set, Tuple, TypeVar

from databricks.sdk import WorkspaceClient

logger = logging.getLogger(__name__)

#: What a failing listing call raises: the SDK's ``DatabricksError`` and the
#: transport errors are ``OSError``; configuration and auth errors are ``ValueError``.
_LISTING_ERRORS = (OSError, ValueError)

#: The REST API's largest page.
_API_PAGE_SIZE = 100

_Item = TypeVar("_Item")


@dataclass(frozen=True)
class _ListRequest:
    """What one instance-listing call needs: the client, its headers and the filter."""

    client: WorkspaceClient
    headers: Dict[str, str]
    search: Optional[str]


def _as_mapping(value: object) -> Mapping[str, object]:
    """``value`` if it is a mapping, else an empty mapping (SDK payloads are loosely typed)."""
    return value if isinstance(value, Mapping) else {}


def _as_dicts(value: object) -> List[Mapping[str, object]]:
    """The mapping entries of a list payload; anything else yields no entries."""
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, Mapping)]


def _text(value: object) -> str:
    return value if isinstance(value, str) else ""


def _matches(search: Optional[str], name: str) -> bool:
    """Whether ``name`` passes the case-insensitive substring filter."""
    return not search or search.lower() in name.lower()


def _autoscaling_capacity(proj: Mapping[str, object]) -> Optional[str]:
    """``CU_min-max`` from a project's default endpoint settings, if both limits are set."""
    status = _as_mapping(proj.get("status"))
    des = _as_mapping(status.get("default_endpoint_settings"))
    min_cu = des.get("autoscaling_limit_min_cu")
    max_cu = des.get("autoscaling_limit_max_cu")
    if isinstance(min_cu, (int, float, str)) and isinstance(max_cu, (int, float, str)):
        return f"CU_{int(min_cu)}-{int(max_cu)}"
    return None


def _paginate(
    items: List[_Item], page: int, page_size: int
) -> Tuple[List[_Item], int, int, int]:
    """One page of ``items``: ``(page_items, total, total_pages, clamped_page)``."""
    total = len(items)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(1, min(page, total_pages))
    start = (page - 1) * page_size
    return items[start : start + page_size], total, total_pages, page


def _list_provisioned_items(
    request: _ListRequest, items: List[Dict[str, object]]
) -> None:
    """Append the provisioned instances matching the search to ``items``."""
    try:
        resp = _as_mapping(
            request.client.api_client.do(
                "GET",
                "/api/2.0/database/instances",
                query={"page_size": _API_PAGE_SIZE},
                headers=request.headers,
            )
        )
        for inst_data in _as_dicts(resp.get("database_instances")):
            name = _text(inst_data.get("name"))
            if not _matches(request.search, name):
                continue
            items.append(
                {
                    "name": name,
                    "state": inst_data.get("state"),
                    "capacity": inst_data.get("capacity"),
                    "read_write_dns": inst_data.get("read_write_dns"),
                    "node_count": inst_data.get("node_count"),
                    "type": "provisioned",
                }
            )
    except _LISTING_ERRORS as e:
        logger.warning("Error listing provisioned instances: %s", e)


def _autoscaling_page(
    request: _ListRequest, page_token: Optional[str]
) -> Mapping[str, object]:
    """One page of the autoscaling projects listing."""
    query: Dict[str, object] = {"page_size": _API_PAGE_SIZE}
    if page_token:
        query["page_token"] = page_token
    return _as_mapping(
        request.client.api_client.do(
            "GET",
            "/api/2.0/postgres/projects",
            query=query,
            headers=request.headers,
        )
    )


def _list_autoscaling_items(
    request: _ListRequest,
    items: List[Dict[str, object]],
    provisioned_names: Set[object],
    needed: int,
) -> None:
    """Append autoscaling projects, page by page, until ``needed`` items are seen.

    The REST API max page_size is 100 and doesn't support search, so pages
    are fetched until there are enough matching results.
    """
    try:
        pg_token: Optional[str] = None
        while True:
            resp = _autoscaling_page(request, pg_token)
            for proj in _as_dicts(resp.get("projects")):
                proj_name = _text(proj.get("name")).removeprefix("projects/")
                if proj_name in provisioned_names:
                    continue
                if not _matches(request.search, proj_name):
                    continue
                items.append(
                    {
                        "name": proj_name,
                        "state": "AVAILABLE",
                        "capacity": _autoscaling_capacity(proj),
                        "read_write_dns": None,
                        "node_count": None,
                        "type": "autoscaling",
                    }
                )

            pg_token = _text(resp.get("next_page_token")) or None
            # Stop if no more pages or we have enough items
            if not pg_token or len(items) >= needed:
                break
    except _LISTING_ERRORS as e:
        logger.warning("Error listing autoscaling projects: %s", e)


def _endpoint_host(request: _ListRequest, project_name: object) -> Optional[object]:
    """The read-write host of a project's production endpoint, if it has one."""
    ep_resp = _as_mapping(
        request.client.api_client.do(
            "GET",
            f"/api/2.0/postgres/projects/{project_name}/branches/production/endpoints",
            query={"page_size": 1},
            headers=request.headers,
        )
    )
    for ep in _as_dicts(ep_resp.get("endpoints")):
        hosts = _as_mapping(_as_mapping(ep.get("status")).get("hosts"))
        host = hosts.get("host")
        if host:
            return host
    return None


def _resolve_autoscaling_dns(
    request: _ListRequest, page_items: List[Dict[str, object]]
) -> None:
    """Look up the read-write host of each autoscaling item on this page, lazily."""
    for item in page_items:
        if item["type"] != "autoscaling" or item.get("read_write_dns"):
            continue
        try:
            host = _endpoint_host(request, item["name"])
        except _LISTING_ERRORS as exc:
            logger.debug("Lakebase endpoint lookup skipped: %s", exc)
            continue
        if host:
            item["read_write_dns"] = host


def list_instance_page(
    client: WorkspaceClient, search: Optional[str], page: int, page_size: int
) -> Dict[str, object]:
    """One page of instances, provisioned first, with the paging totals.

    Fetches one page at a time from both the provisioned (DatabaseAPI) and
    autoscaling (PostgresAPI) backends using REST-level pagination, then looks up
    the read-write host of the autoscaling projects on the returned page only.
    """
    headers: Dict[str, str] = {"Accept": "application/json"}
    if client.config.workspace_id:
        headers["X-Databricks-Org-Id"] = str(client.config.workspace_id)
    request = _ListRequest(client=client, headers=headers, search=search)

    # --- 1. Provisioned instances (one page from REST API) ---
    items: List[Dict[str, object]] = []
    _list_provisioned_items(request, items)
    provisioned_names = {i["name"] for i in items}

    # --- 2. Autoscaling projects (paginated REST API) ---
    # Collect enough projects to fill the requested page.
    _list_autoscaling_items(request, items, provisioned_names, page * page_size)

    page_items, total, total_pages, page = _paginate(items, page, page_size)
    _resolve_autoscaling_dns(request, page_items)

    return {
        "items": page_items,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "has_more": page < total_pages,
    }
