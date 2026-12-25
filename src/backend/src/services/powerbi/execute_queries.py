"""Power BI Execute Queries extraction: relationships and measures.

Split out of ``pipeline_config.py`` (API 1 and API 2 of its extraction). Loaded standalone too,
by file path (see ``pipeline_config``), so the sibling imports mirror its two branches.
"""

from __future__ import annotations

import requests

if __package__:
    from .http_retry import send_with_throttle_retry
    from .pbi_request import _headers, _pbi_id
    from .pbi_shared import _check_response
else:
    import importlib.util as _ilu
    from pathlib import Path as _Path
    from types import ModuleType

    def _load_sibling(_mod_name: str, _filename: str) -> ModuleType:
        _spec = _ilu.spec_from_file_location(
            _mod_name, _Path(__file__).resolve().parent / _filename
        )
        if _spec is None or _spec.loader is None:
            raise ImportError(_filename)
        _mod = _ilu.module_from_spec(_spec)
        _spec.loader.exec_module(_mod)
        return _mod

    _pbi_request_mod = _load_sibling("kasal_pbi_request_cli", "pbi_request.py")
    _headers = _pbi_request_mod._headers
    _pbi_id = _pbi_request_mod._pbi_id
    _http_retry_mod = _load_sibling("kasal_http_retry_cli", "http_retry.py")
    send_with_throttle_retry = _http_retry_mod.send_with_throttle_retry
    _pbi_shared_mod = _load_sibling("kasal_pbi_shared_cli", "pbi_shared.py")
    _check_response = _pbi_shared_mod._check_response


def _execute_queries(
    token: str, workspace_id: str, dataset_id: str, query: str
) -> requests.Response:
    url = f"https://api.powerbi.com/v1.0/myorg/groups/{_pbi_id(workspace_id)}/datasets/{_pbi_id(dataset_id)}/executeQueries"
    body = {"queries": [{"query": query}], "serializerSettings": {"includeNulls": True}}
    headers = _headers(token)
    return send_with_throttle_retry(
        lambda: requests.post(url, headers=headers, json=body, timeout=60),  # fixed Power BI host, ids validated — nosemgrep: tmp.databricks.ssrf.requests-user-url  # fmt: skip
        "executeQueries",
    )


def _row_get(row: dict, col: str, default: str = "") -> str:
    """Read a Power BI executeQueries result column, tolerant of key format.

    The API returns column keys either bracketed (``[Measure Name]``) or
    unbracketed (``Measure Name``) depending on the query/permission path.
    Reading only the bracketed form silently yields empty strings for the
    unbracketed one — how measure DAX went missing (471 measures, 0 with DAX).
    """
    bare = col.strip("[]")
    val = row.get(f"[{bare}]")
    if val is None:
        val = row.get(bare)
    return val if val is not None else default


# ═══════════════════════════════════════════════════════════════════════
# API 1: Execute Queries — INFO.VIEW.RELATIONSHIPS()
# ═══════════════════════════════════════════════════════════════════════


def extract_relationships(token: str, workspace_id: str, dataset_id: str) -> list[dict]:
    """Call INFO.VIEW.RELATIONSHIPS() → list of relationship dicts."""
    query = "EVALUATE INFO.VIEW.RELATIONSHIPS()"
    resp = _execute_queries(token, workspace_id, dataset_id, query)
    _check_response(resp, "API 1 (Relationships)")
    data = resp.json()

    rows = data.get("results", [{}])[0].get("tables", [{}])[0].get("rows", [])
    return [
        {
            "from_table": row.get("[FromTable]", ""),
            "from_column": row.get("[FromColumn]", ""),
            "from_cardinality": row.get("[FromCardinality]", ""),
            "to_table": row.get("[ToTable]", ""),
            "to_column": row.get("[ToColumn]", ""),
            "to_cardinality": row.get("[ToCardinality]", ""),
            "is_active": row.get("[IsActive]", True),
            "id": row.get("[ID]", ""),
        }
        for row in rows
    ]


# ═══════════════════════════════════════════════════════════════════════
# API 2: Execute Queries — $SYSTEM.MDSCHEMA_MEASURES
# ═══════════════════════════════════════════════════════════════════════


def _measures_from_rows(rows: list[dict]) -> list[dict]:
    """Measure dicts from executeQueries rows; ``__``-prefixed system measures are dropped."""
    measures = []
    for row in rows:
        name = _row_get(row, "Measure Name")
        if name.startswith("__"):
            continue
        measures.append(
            {
                "measure_name": name,
                "table_name": _row_get(row, "Table"),
                "expression": _row_get(row, "Expression"),
                "description": _row_get(row, "Description"),
            }
        )
    return measures


def extract_measures(token: str, workspace_id: str, dataset_id: str) -> list[dict]:
    """Extract measures via Execute Queries API.

    Tries DMV query ($SYSTEM.MDSCHEMA_MEASURES) first, falls back to
    EVALUATE INFO.VIEW.MEASURES() if the DMV returns 400.
    """
    # Strategy 1: DMV query (richer — includes EXPRESSION)
    dmv_query = (
        "SELECT "
        "[MEASURE_NAME] as [Measure Name], "
        "[EXPRESSION] as [Expression], "
        "[DESCRIPTION] as [Description], "
        "[MEASUREGROUP_NAME] as [Table] "
        "FROM $SYSTEM.MDSCHEMA_MEASURES"
    )
    resp = _execute_queries(token, workspace_id, dataset_id, dmv_query)

    if resp.status_code == 200:
        data = resp.json()
        rows = data.get("results", [{}])[0].get("tables", [{}])[0].get("rows", [])
        return _measures_from_rows(rows)

    # Strategy 2: DAX INFO function (works with SP workspace member)
    print(
        f"  DMV query returned {resp.status_code}, falling back to EVALUATE INFO.VIEW.MEASURES()..."
    )
    fallback_query = (
        "EVALUATE SELECTCOLUMNS("
        "INFO.VIEW.MEASURES(), "
        '"Measure Name", [Name], '
        '"Table", [Table], '
        '"Expression", [Expression], '
        '"Description", [Description]'
        ")"
    )
    resp2 = _execute_queries(token, workspace_id, dataset_id, fallback_query)
    _check_response(resp2, "API 2 (Measures fallback via INFO.VIEW.MEASURES)")
    data2 = resp2.json()

    rows2 = data2.get("results", [{}])[0].get("tables", [{}])[0].get("rows", [])
    return _measures_from_rows(rows2)
