"""Power BI API extraction and pipeline-configuration derivation.

Shared by the pipeline config and UC metric view tools. Authentication supplied
by tools still goes through AadService; the standalone CLI uses get_token.
This module has no CLI argument parsing or process-exit behavior.

This module is the facade. The extraction and derivation helpers live in sibling
modules (``execute_queries``, ``admin_parse``, ``tmdl_model``, ``column_rules``,
``measure_derivations``, ``visual_synonyms``, ``pbi_shared``, ``config_skeleton``) and are
re-exported here, so ``pipeline_config.<name>`` keeps working. The token helpers, the Admin
Scanner call, the report-definition extraction and ``build_config`` stay here.
"""

from __future__ import annotations

import base64
import json
import time
from typing import Any, cast

__all__ = [
    "get_token",
    "get_fabric_token",
    "extract_relationships",
    "extract_measures",
    "trigger_admin_scan",
    "parse_admin_tables",
    "extract_report_definition",
    "fetch_tmdl",
    "fetch_tmdl_parts",
    "parse_tmdl_to_admin_tables",
    "build_config",
    "to_snake_case",
    "derive_join_key_map",
    "derive_enrichment_joins",
    "derive_dim_alias_map",
    "derive_switch_decompositions",
    "derive_calculation_groups",
    "derive_filter_sets",
    "derive_measure_resolutions",
    "derive_measure_usage",
    "derive_column_overrides",
    "derive_mapping_only_tables",
    "derive_column_metadata",
    "derive_column_alias_map",
    "derive_parameter_defaults",
    "derive_name_prefixes",
    "derive_dimension_exclusions",
    "derive_period_dims",
    "derive_measure_metadata",
    "derive_dimension_metadata",
]

import requests

# Also loaded standalone, by file path, via generate_config.py's CLI fallback:
# there `__package__` is falsy (no parent package), so neither an absolute nor a
# relative sibling import works. Mirror generate_config.py's `if __package__:`
# branch rather than picking one import form.
if __package__:
    # Names this module does not call are re-exported with the explicit
    # ``name as name`` form, so ``pipeline_config.<name>`` keeps working for
    # callers and tests.
    from .admin_parse import parse_admin_expressions as parse_admin_expressions
    from .admin_parse import parse_admin_tables
    from .calculation_groups import derive_calculation_groups
    from .column_rules import _ETL_PLUMBING_COLUMNS as _ETL_PLUMBING_COLUMNS
    from .column_rules import _is_etl_plumbing as _is_etl_plumbing
    from .column_rules import (
        derive_column_alias_map,
        derive_column_metadata,
        derive_column_overrides,
        derive_dimension_exclusions,
        derive_name_prefixes,
        derive_parameter_defaults,
        derive_period_dims,
    )
    from .config_skeleton import _build_fact_join_map_skeleton
    from .config_skeleton import _detect_cwc_filter_column as _detect_cwc_filter_column
    from .config_skeleton import _identify_fact_tables, human_input_keys
    from .custom_function_resolution import derive_fx_otckpi_resolutions
    from .execute_queries import _execute_queries as _execute_queries
    from .execute_queries import _row_get as _row_get
    from .execute_queries import extract_measures, extract_relationships
    from .fabric_definition import fetch_model_tmdl, fetch_report_parts
    from .http_retry import send_with_throttle_retry
    from .mapping_only_tables import derive_mapping_only_tables
    from .measure_derivations import (
        derive_filter_sets,
        derive_measure_resolutions,
        derive_measure_usage,
    )
    from .pbi_request import _headers, _pbi_id
    from .pbi_shared import _check_response
    from .pbi_shared import _humanize as _humanize
    from .relationship_config import _get_dim_columns as _get_dim_columns
    from .relationship_config import (
        derive_dim_alias_map,
        derive_enrichment_joins,
        derive_join_key_map,
        to_snake_case,
    )
    from .report_discovery import discover_report_id as discover_report_id
    from .switch_decomposition import (
        _resolve_referenced_measure_dax as _resolve_referenced_measure_dax,
    )
    from .switch_decomposition import (
        derive_geo_switch_decompositions,
        derive_switch_decompositions,
    )
    from .tmdl_model import _TMDL_MEASURE as _TMDL_MEASURE
    from .tmdl_model import _tmdl_measures as _tmdl_measures
    from .tmdl_model import parse_tmdl_expressions as parse_tmdl_expressions
    from .tmdl_model import parse_tmdl_to_admin_tables
    from .tmdl_text import indent_width as indent_width
    from .tmdl_text import read_expression as read_expression
    from .tmdl_text import shared_expressions as shared_expressions
    from .tmdl_text import unquote_name as unquote_name
    from .visual_synonyms import (
        _extract_synonyms_from_visual as _extract_synonyms_from_visual,
    )
    from .visual_synonyms import (
        _extract_visual_synonym_map as _extract_visual_synonym_map,
    )
    from .visual_synonyms import (
        derive_dimension_metadata,
        derive_measure_metadata,
    )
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
    _pbi_shared_mod = _load_sibling("kasal_pbi_shared_cli", "pbi_shared.py")
    _check_response = _pbi_shared_mod._check_response
    _humanize = _pbi_shared_mod._humanize
    _http_retry_mod = _load_sibling("kasal_http_retry_cli", "http_retry.py")
    send_with_throttle_retry = _http_retry_mod.send_with_throttle_retry
    _fabric_mod = _load_sibling("kasal_fabric_definition_cli", "fabric_definition.py")
    fetch_report_parts = _fabric_mod.fetch_report_parts
    fetch_model_tmdl = _fabric_mod.fetch_model_tmdl
    _switch_mod = _load_sibling(
        "kasal_switch_decomposition_cli", "switch_decomposition.py"
    )
    derive_switch_decompositions = _switch_mod.derive_switch_decompositions
    derive_geo_switch_decompositions = _switch_mod.derive_geo_switch_decompositions
    _resolve_referenced_measure_dax = _switch_mod._resolve_referenced_measure_dax
    _calc_groups_mod = _load_sibling(
        "kasal_calculation_groups_cli", "calculation_groups.py"
    )
    derive_calculation_groups = _calc_groups_mod.derive_calculation_groups
    _custom_fn_mod = _load_sibling(
        "kasal_custom_function_resolution_cli", "custom_function_resolution.py"
    )
    derive_fx_otckpi_resolutions = _custom_fn_mod.derive_fx_otckpi_resolutions
    _mapping_only_mod = _load_sibling(
        "kasal_mapping_only_tables_cli", "mapping_only_tables.py"
    )
    derive_mapping_only_tables = _mapping_only_mod.derive_mapping_only_tables
    _report_discovery_mod = _load_sibling(
        "kasal_report_discovery_cli", "report_discovery.py"
    )
    discover_report_id = _report_discovery_mod.discover_report_id
    _relationship_mod = _load_sibling(
        "kasal_relationship_config_cli", "relationship_config.py"
    )
    to_snake_case = _relationship_mod.to_snake_case
    derive_join_key_map = _relationship_mod.derive_join_key_map
    derive_enrichment_joins = _relationship_mod.derive_enrichment_joins
    derive_dim_alias_map = _relationship_mod.derive_dim_alias_map
    _get_dim_columns = _relationship_mod._get_dim_columns
    _execute_mod = _load_sibling("kasal_execute_queries_cli", "execute_queries.py")
    _execute_queries = _execute_mod._execute_queries
    _row_get = _execute_mod._row_get
    extract_relationships = _execute_mod.extract_relationships
    extract_measures = _execute_mod.extract_measures
    _admin_parse_mod = _load_sibling("kasal_admin_parse_cli", "admin_parse.py")
    parse_admin_tables = _admin_parse_mod.parse_admin_tables
    parse_admin_expressions = _admin_parse_mod.parse_admin_expressions
    _tmdl_text_mod = _load_sibling("kasal_tmdl_text_cli", "tmdl_text.py")
    indent_width = _tmdl_text_mod.indent_width
    read_expression = _tmdl_text_mod.read_expression
    shared_expressions = _tmdl_text_mod.shared_expressions
    unquote_name = _tmdl_text_mod.unquote_name
    _tmdl_model_mod = _load_sibling("kasal_tmdl_model_cli", "tmdl_model.py")
    _TMDL_MEASURE = _tmdl_model_mod._TMDL_MEASURE
    _tmdl_measures = _tmdl_model_mod._tmdl_measures
    parse_tmdl_to_admin_tables = _tmdl_model_mod.parse_tmdl_to_admin_tables
    parse_tmdl_expressions = _tmdl_model_mod.parse_tmdl_expressions
    _column_rules_mod = _load_sibling("kasal_column_rules_cli", "column_rules.py")
    _ETL_PLUMBING_COLUMNS = _column_rules_mod._ETL_PLUMBING_COLUMNS
    _is_etl_plumbing = _column_rules_mod._is_etl_plumbing
    derive_column_metadata = _column_rules_mod.derive_column_metadata
    derive_column_alias_map = _column_rules_mod.derive_column_alias_map
    derive_column_overrides = _column_rules_mod.derive_column_overrides
    derive_dimension_exclusions = _column_rules_mod.derive_dimension_exclusions
    derive_name_prefixes = _column_rules_mod.derive_name_prefixes
    derive_parameter_defaults = _column_rules_mod.derive_parameter_defaults
    derive_period_dims = _column_rules_mod.derive_period_dims
    _skeleton_mod = _load_sibling("kasal_config_skeleton_cli", "config_skeleton.py")
    _identify_fact_tables = _skeleton_mod._identify_fact_tables
    _build_fact_join_map_skeleton = _skeleton_mod._build_fact_join_map_skeleton
    _detect_cwc_filter_column = _skeleton_mod._detect_cwc_filter_column
    human_input_keys = _skeleton_mod.human_input_keys
    _measure_mod = _load_sibling(
        "kasal_measure_derivations_cli", "measure_derivations.py"
    )
    derive_filter_sets = _measure_mod.derive_filter_sets
    derive_measure_resolutions = _measure_mod.derive_measure_resolutions
    derive_measure_usage = _measure_mod.derive_measure_usage
    _visual_mod = _load_sibling("kasal_visual_synonyms_cli", "visual_synonyms.py")
    _extract_synonyms_from_visual = _visual_mod._extract_synonyms_from_visual
    _extract_visual_synonym_map = _visual_mod._extract_visual_synonym_map
    derive_measure_metadata = _visual_mod.derive_measure_metadata
    derive_dimension_metadata = _visual_mod.derive_dimension_metadata


# ═══════════════════════════════════════════════════════════════════════
# Auth
# ═══════════════════════════════════════════════════════════════════════


def get_token(tenant_id: str, client_id: str, client_secret: str) -> str:
    """Acquire OAuth2 token via client_credentials grant (Service Principal).

    Helper used by the generate_config CLI. The Pipeline Config Generator
    *tool* does not call this — it resolves tokens through the shared
    ``AadService`` (which also supports Service Account and User-OAuth), then
    passes the resulting token into the ``extract_*`` functions below.
    """
    url = f"https://login.microsoftonline.com/{_pbi_id(tenant_id)}/oauth2/v2.0/token"
    resp = requests.post(  # fixed Entra login host, tenant id validated — nosemgrep: tmp.databricks.ssrf.requests-user-url
        url,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "https://analysis.windows.net/powerbi/api/.default",
        },
        timeout=30,
    )
    _check_response(resp, f"Auth (client_id={client_id[:8]}...)")
    return cast(str, resp.json()["access_token"])


def fetch_tmdl(fabric_token: str, workspace_id: str, dataset_id: str) -> Any:
    """The semantic model's TMDL definition (``fabric_definition.ModelDefinition``): its
    ``{path, payload}`` parts, or why there are none and whether that may pass. A transient
    failure is asked again (``fetch_model_tmdl``) before it is given up. Never raises; an
    id that is not one path segment is refused before any request (``post_definition``).
    """
    return fetch_model_tmdl(fabric_token, workspace_id, dataset_id)


def fetch_tmdl_parts(
    fabric_token: str, workspace_id: str, dataset_id: str
) -> list[dict] | None:
    """The TMDL parts of :func:`fetch_tmdl`, or ``None`` when there are none."""
    parts = fetch_tmdl(fabric_token, workspace_id, dataset_id).parts
    return cast("list[dict] | None", parts)


# ═══════════════════════════════════════════════════════════════════════
# API 3: Admin Scanner — Workspace Scan
# ═══════════════════════════════════════════════════════════════════════


def trigger_admin_scan(
    admin_token: str,
    workspace_id: str,
    poll_interval: int = 5,
    max_wait: int = 300,
) -> dict[str, Any]:
    """Trigger workspace scan, poll until complete, return result.

    Returns dict with 'datasets' list, each containing 'tables' with
    columns, M-Query expressions, etc.
    """
    base = "https://api.powerbi.com/v1.0/myorg/admin/workspaces"

    # Step 1: Trigger scan
    trigger_url = f"{base}/getInfo?datasetSchema=true&datasetExpressions=true"
    trigger_headers = _headers(admin_token)
    resp = send_with_throttle_retry(
        lambda: requests.post(
            trigger_url,
            headers=trigger_headers,
            json={"workspaces": [workspace_id]},
            timeout=30,
        ),
        "Admin scan trigger",
    )
    _check_response(resp, "API 3 (Admin Scan trigger)")
    scan_id = resp.json().get("id")
    if not scan_id:
        raise RuntimeError(f"No scan ID returned: {resp.json()}")

    print(f"  Admin scan triggered: {scan_id}")

    # Step 2: Poll until complete
    status_url = f"{base}/scanStatus/{_pbi_id(scan_id)}"
    elapsed = 0
    while elapsed < max_wait:
        time.sleep(poll_interval)
        elapsed += poll_interval
        status_resp = send_with_throttle_retry(
            lambda: requests.get(  # fixed Power BI host, scan id validated — nosemgrep: tmp.databricks.ssrf.requests-user-url
                status_url, headers=_headers(admin_token), timeout=30
            ),
            "Admin scan poll",
        )
        _check_response(status_resp, "API 3 (Admin Scan poll)")
        status = status_resp.json().get("status", "")
        if status == "Succeeded":
            break
        if status in ("Failed", "Error"):
            raise RuntimeError(f"Admin scan failed: {status_resp.json()}")
        print(f"  Scan status: {status} ({elapsed}s elapsed)")
    else:
        raise RuntimeError(f"Admin scan timed out after {max_wait}s")

    # Step 3: Get results
    result_url = f"{base}/scanResult/{_pbi_id(scan_id)}"
    result_resp = send_with_throttle_retry(
        lambda: requests.get(result_url, headers=_headers(admin_token), timeout=60),  # fixed Power BI host, scan id validated — nosemgrep: tmp.databricks.ssrf.requests-user-url  # fmt: skip
        "Admin scan result",
    )
    _check_response(result_resp, "API 3 (Admin Scan result)")
    return cast("dict[str, Any]", result_resp.json())


# ═══════════════════════════════════════════════════════════════════════
# API 4: Report Definition (optional)
# ═══════════════════════════════════════════════════════════════════════


def get_fabric_token(
    tenant_id: str,
    client_id: str,
    client_secret: str | None = None,
    username: str | None = None,
    password: str | None = None,
) -> str:
    """Acquire a Microsoft Fabric-scoped OAuth token (different scope from PBI API).

    Supports both Service Principal (client_credentials) and Service Account
    (ROPC password grant, when username + password are supplied). The SA grant
    is what lets an SA-only caller read the model via TMDL when the Power BI
    Admin Scanner rejects the service-account token.
    """
    url = f"https://login.microsoftonline.com/{_pbi_id(tenant_id)}/oauth2/v2.0/token"
    scope = "https://api.fabric.microsoft.com/.default"

    if username and password:
        data: dict[str, str | None] = {
            "grant_type": "password",
            "client_id": client_id,
            "username": username,
            "password": password,
            "scope": scope,
        }
        if client_secret:
            data["client_secret"] = client_secret
        context = "Auth (Fabric API, service account)"
    else:
        data = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": scope,
        }
        context = "Auth (Fabric API)"

    resp = send_with_throttle_retry(lambda: requests.post(url, data=data, timeout=30), context)  # fixed Entra login host, tenant id validated — nosemgrep: tmp.databricks.ssrf.requests-user-url  # fmt: skip
    _check_response(resp, context)
    return cast(str, resp.json()["access_token"])


def _report_fabric_token(
    token: str,
    tenant_id: str | None,
    client_id: str | None,
    client_secret: str | None,
) -> str:
    """A Fabric-scoped token when the service-principal credentials are given, else the PBI token."""
    if tenant_id and client_id and client_secret:
        try:
            return get_fabric_token(tenant_id, client_id, client_secret)
        except Exception as e:
            print(f"  Fabric token failed ({e}), trying PBI token...")
    return token


def _legacy_fallback_warnings(used_legacy: bool) -> list[str]:
    """The warning naming the PBIR-Legacy fallback, when it was used."""
    warnings: list[str] = []
    if used_legacy:
        warnings.append(
            "Report definition: the service could not convert this report to PBIR; "
            "its legacy definition was converted locally. Saving the report once in PBIR "
            "format makes the definition exact."
        )
        print(f"  {warnings[0]}")
    return warnings


def _decode_report_part(part: dict) -> dict[str, object]:
    """One PBIR part with its payload decoded from base64, and parsed when it is JSON."""
    path = str(part.get("path", ""))
    payload = part.get("payload", "")
    decoded: object = payload
    if part.get("payloadType") == "InlineBase64" and payload:
        try:
            decoded = base64.b64decode(str(payload)).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            decoded = payload
    parsed = decoded
    if isinstance(decoded, str) and decoded.strip().startswith(("{", "[")):
        try:
            parsed = json.loads(decoded)
        except json.JSONDecodeError:
            parsed = decoded
    return {"path": path, "payload": parsed}


def extract_report_definition(
    token: str,
    workspace_id: str,
    report_id: str,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> dict | None:
    """Get PBIR report definition → visual bindings.

    The Fabric getDefinition API requires a Fabric-scoped token. If
    tenant_id/client_id/client_secret are provided, acquires a separate
    Fabric token. Otherwise tries with the PBI token (may fail).

    A report the service cannot convert to PBIR is read in its legacy shape and
    converted locally (``fabric_definition.fetch_report_parts``); the result then
    carries a ``warnings`` list naming that fallback.

    Returns ``{"definition": {"parts": [{path, payload}]}}`` (payloads decoded to
    JSON where they are JSON) or None if unavailable.
    """
    fabric_token = _report_fabric_token(token, tenant_id, client_id, client_secret)

    url = (
        f"https://api.fabric.microsoft.com/v1/workspaces/{_pbi_id(workspace_id)}"
        f"/reports/{_pbi_id(report_id)}/getDefinition"
    )
    try:
        parts, used_legacy = fetch_report_parts(url, fabric_token)
    except Exception as e:
        print(f"  Report definition unavailable: {e}")
        return None

    warnings = _legacy_fallback_warnings(used_legacy)
    if not parts:
        print("  Report definition: no parts found")
        return {"definition": {"parts": []}, "warnings": warnings}

    decoded_parts = [_decode_report_part(part) for part in parts]
    print(f"  Report definition: {len(decoded_parts)} parts")
    print(f"  Parts: {[p['path'] for p in decoded_parts[:10]]}")
    return {"definition": {"parts": decoded_parts}, "warnings": warnings}


# ═══════════════════════════════════════════════════════════════════════
# Assembly — Build the full 26-key config
# ═══════════════════════════════════════════════════════════════════════


def build_config(
    relationships: list[dict],
    measures: list[dict],
    admin_tables: dict[str, dict],
    report_def: dict | None = None,
    catalog: str = "main",
    schema: str = "default",
) -> dict[str, Any]:
    """Assemble all config keys into pipeline_config.json format."""
    config: dict[str, Any] = {}

    # ── Auto-derived keys ──────────────────────────────────────────

    # 1. join_key_map
    config["join_key_map"] = derive_join_key_map(relationships, admin_tables)

    # 2. fact_join_map (human-input heavy — provide skeleton with TODO)
    fact_tables = _identify_fact_tables(relationships, admin_tables)
    config["fact_join_map"] = _build_fact_join_map_skeleton(
        fact_tables, relationships, measures
    )

    # 3. enrichment_joins
    config["enrichment_joins"] = derive_enrichment_joins(relationships, admin_tables)

    # 4. filter_sets, and 5. switch_decompositions (internal keys cleaned)
    switch_decomps = _collect_switch_decompositions(measures, fact_tables, admin_tables)
    config["filter_sets"] = derive_filter_sets(measures, switch_decomps)
    config["switch_decompositions"] = _strip_switch_decompositions(switch_decomps)

    # 6 – 13. column overrides, calculation groups, measure and dimension metadata
    config.update(_measure_keys(measures, admin_tables, report_def))
    # 14 – 20b. column metadata, aliases, prefixes, parameters, joins, period dims
    config.update(_column_keys(relationships, admin_tables))

    # ── Human-input keys (TODO markers) ──────────────────────────
    config.update(human_input_keys(measures, admin_tables, switch_decomps))

    # ── Final pass: resolve {catalog}/{schema} placeholders ───────────
    # Several derivers (enrichment join sources, mapping-only source tables)
    # template dim/source tables as "{catalog}.{schema}.<table>" because they do
    # not receive the target catalog/schema. Those literals survive into the
    # emitted join `source:` and make the view non-runnable. build_config DOES
    # know catalog/schema, so substitute them everywhere in one place — this
    # catches every current and future placeholder source.
    config = _resolve_catalog_schema_placeholders(config, catalog, schema)

    return config


def _without_internal_keys(entry: dict) -> dict:
    """``entry`` without its ``_``-prefixed internal hint keys."""
    return {k: v for k, v in entry.items() if not k.startswith("_")}


def _collect_switch_decompositions(
    measures: list[dict],
    fact_tables: set[str],
    admin_tables: dict[str, dict],
) -> dict[str, list[dict]]:
    """SWITCH, geo-selector and custom-function decompositions, one bucket per table."""
    switch_decomps = derive_switch_decompositions(measures, fact_tables)
    # Merge geo-selector (plant/company) SWITCH decompositions — these emit BOTH
    # branches as real-SQL measures (plant_<base> + company_<base>), recovering
    # the company variant the single PBI SWITCH measure would otherwise collapse.
    geo_decomps = derive_geo_switch_decompositions(measures, fact_tables)
    for _tbl, _entries in geo_decomps.items():
        switch_decomps.setdefault(_tbl, []).extend(_entries)
    # Merge named custom-DAX-function resolutions (fx_OTCKPI and friends) — a
    # different shape from a SWITCH (a library function call, not a branch
    # dispatcher) but the same downstream contract, so it shares the same
    # switch_decompositions bucket table_processor.py's Step 6 already reads.
    fx_decomps = derive_fx_otckpi_resolutions(measures, admin_tables)
    for _tbl, _entries in fx_decomps.items():
        switch_decomps.setdefault(_tbl, []).extend(_entries)
    return switch_decomps


def _strip_switch_decompositions(
    switch_decomps: dict[str, list[dict]],
) -> dict[str, list[dict]]:
    """The decompositions per table with their internal ``_`` keys removed."""
    return {
        table_key: [_without_internal_keys(d) for d in decomps]
        for table_key, decomps in switch_decomps.items()
    }


def _measure_keys(
    measures: list[dict],
    admin_tables: dict[str, dict],
    report_def: dict | None,
) -> dict[str, object]:
    """Config keys 6 – 13: column overrides, calculation groups, measure resolutions and usage,
    mapping-only tables, dimension exclusions, and the visual-derived measure and dimension
    metadata."""
    keys: dict[str, object] = {}
    # 6. column_overrides
    keys["column_overrides"] = derive_column_overrides(measures, admin_tables)
    # 6b. calculation_groups — real PBI Calculation Group definitions, when the
    # Admin Scanner tier ran (parse_admin_tables carries `calculation_group`
    # raw off each table). `metric_view_utils/table_processor.py`'s
    # `expand_calculation_groups` already consumes this key; before this it
    # was never produced. Empty list (not present at all in most models) is a
    # correct, expected no-op for `expand_calculation_groups`.
    keys["calculation_groups"] = derive_calculation_groups(admin_tables)
    # 7. measure_resolutions
    keys["measure_resolutions"] = {
        ref: _without_internal_keys(entry)
        for ref, entry in derive_measure_resolutions(measures).items()
    }
    # 7b. measure_usage — how many other measures reference each measure
    # (in-degree). Surfaced on TODOs + the UCMV overview so reviewers prioritize
    # high-impact gaps. Measure→measure references only (not visual usage).
    keys["measure_usage"] = derive_measure_usage(measures)
    # 8. mapping_only_tables
    keys["mapping_only_tables"] = {
        tbl: _without_internal_keys(entry)
        for tbl, entry in derive_mapping_only_tables(measures, admin_tables).items()
    }
    # 9. dimension_exclusions
    keys["dimension_exclusions"] = derive_dimension_exclusions(admin_tables)
    # 10. measure_metadata
    keys["measure_metadata"] = derive_measure_metadata(report_def)
    # 11. comment_overrides
    keys["comment_overrides"] = {}
    # 12. dimension_metadata
    keys["dimension_metadata"] = derive_dimension_metadata(report_def)
    # 13. dimension_order
    keys["dimension_order"] = {}
    return keys


def _column_keys(
    relationships: list[dict],
    admin_tables: dict[str, dict],
) -> dict[str, object]:
    """Config keys 14 – 20b: column metadata and aliases, name prefixes, parameter defaults,
    join aliases, the model's table list, and the period dimensions."""
    keys: dict[str, object] = {}
    # 14. column_metadata
    keys["column_metadata"] = derive_column_metadata(admin_tables)
    # 15. column_alias_map
    keys["column_alias_map"] = derive_column_alias_map(admin_tables)
    # 16. name_prefixes_to_strip
    keys["name_prefixes_to_strip"] = derive_name_prefixes(admin_tables)
    # 17. parameter_defaults
    keys["parameter_defaults"] = derive_parameter_defaults(admin_tables)
    keys["dim_alias_map"] = derive_dim_alias_map(relationships)  # 18.
    keys["model_tables"] = sorted(admin_tables)  # 18b: refuse foreign-table DAX
    # 19. period_dim_priority + 20. int_period_dims
    period_dims, int_dims = derive_period_dims(admin_tables)
    keys["period_dim_priority"] = period_dims
    keys["int_period_dims"] = int_dims
    return keys


def _resolve_catalog_schema_placeholders(obj: Any, catalog: str, schema: str) -> Any:
    """Recursively replace ``{catalog}``/``{schema}`` tokens in all config
    strings with the real target catalog/schema. Leaves everything else
    untouched. Applied once at the end of build_config."""
    if isinstance(obj, str):
        if "{catalog}" in obj or "{schema}" in obj:
            return obj.replace("{catalog}", catalog).replace("{schema}", schema)
        return obj
    if isinstance(obj, dict):
        return {
            k: _resolve_catalog_schema_placeholders(v, catalog, schema)
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [_resolve_catalog_schema_placeholders(v, catalog, schema) for v in obj]
    return obj
