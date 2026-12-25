"""Parsers for an Admin Scanner result: tables, and the model's named expressions.

Split out of ``pipeline_config.py``, which keeps the Admin Scanner network calls
(``trigger_admin_scan``). Pure functions over the scan's JSON, no sibling import, so this module
also loads by file path for the standalone CLI.
"""

from __future__ import annotations


def parse_admin_tables(
    scan_result: dict,
    dataset_id: str | None = None,
) -> dict[str, dict]:
    """Parse admin scan result into table-level dict.

    Args:
        scan_result: Raw scan result from admin API.
        dataset_id: Optional — filter to only this dataset's tables.
            If None, includes tables from ALL datasets in the workspace.

    Returns {table_name: {columns: [...], mquery: "...", measures: [...]}}.
    """
    tables: dict[str, dict] = {}

    workspaces = scan_result.get("workspaces", [])
    for ws in workspaces:
        for dataset in ws.get("datasets", []):
            # Filter by dataset_id if provided
            if dataset_id:
                ds_id = dataset.get("id", "")
                if ds_id.lower() != dataset_id.lower():
                    continue

            for tbl in dataset.get("tables", []):
                name = tbl.get("name", "")
                columns = [
                    {
                        "name": col.get("columnName", col.get("name", "")),
                        "dataType": col.get("dataType", ""),
                        "isHidden": col.get("isHidden", False),
                    }
                    for col in tbl.get("columns", [])
                ]
                source_expr = ""
                for src in tbl.get("source", []):
                    source_expr = src.get("expression", "")

                tables[name] = {
                    "columns": columns,
                    "mquery_expression": source_expr,
                    "measures": tbl.get("measures", []),
                    # Present only when this table IS a Calculation Group (the
                    # Admin Scanner's own schema, not a Kasal invention — see
                    # `calculation_groups.derive_calculation_groups`, which turns
                    # this raw shape into the `{name, items}` list
                    # `expand_calculation_groups` (metric_view_utils/
                    # table_processor.py) expects).
                    "calculation_group": tbl.get("calculationGroup"),
                }
    return tables


def parse_admin_expressions(
    scan_result: dict,
    dataset_id: str | None = None,
) -> dict[str, str]:
    """Parse the model's named/shared expressions out of an admin scan result.

    A dataset's schema splits into ``tables`` (what ``parse_admin_tables``
    reads — loaded tables only) and ``expressions``: named queries NOT loaded
    as a table. Two things live only here, neither visible in ``tables`` at
    all: (1) "staging" queries disabled from load that a real table's M does
    nothing but reference (``let Source = #"Some Staging Query" in Source``)
    — the query's actual Databricks/SQL source is only in ``expressions``;
    (2) model **parameters** (an expression tagged ``IsParameterQuery=true``
    holding the parameter's current literal value) — some tables build their
    physical source from these at model-open time via string concatenation
    rather than a literal, and the table name/schema doesn't exist anywhere
    until that substitution happens.

    Returns ``{name: raw_M_expression}``. Feed to
    ``metric_view_utils.mquery_parser.resolve_mquery_with_context`` (which
    both follows references and evaluates parameter-driven sources) alongside
    a table's own ``mquery_expression`` — without this, both patterns are
    unresolvable no matter how good the per-table M parsing is.
    """
    expressions: dict[str, str] = {}
    for ws in scan_result.get("workspaces", []):
        for dataset in ws.get("datasets", []):
            if dataset_id and dataset.get("id", "").lower() != dataset_id.lower():
                continue
            for expr in dataset.get("expressions", []):
                name = expr.get("name", "")
                if name:
                    expressions[name] = expr.get("expression", "")
    return expressions
