"""Step 7a of the per-table pipeline: the cross-fact ``SUM(alias.val) FILTER (WHERE alias.kbi
= 'CODE')`` filters of pivoted joins, rewritten to the pivoted physical columns."""

from __future__ import annotations

import re
from collections.abc import Mapping

from ..data_classes import TranslationResult


def rewrite_pivot_filters(
    fact_joins: list[dict], all_measures: list[TranslationResult]
) -> None:
    """Rewrite the measures' pivoted-join FILTER expressions for each pivoted fact join."""
    for fj in fact_joins:
        pivot_kbi_map = fj.get("_pivot_kbi_map")
        if not pivot_kbi_map:
            continue
        alias = fj["name"]
        fj_cfg = fj.get("_fact_join_config", {})
        val_col = fj_cfg.get("value_col", "val")
        _cm = fj_cfg.get("column_map", {})
        val_col = _cm.get(val_col, val_col)
        kbi_col = fj_cfg.get("pivot_col", "kbi_col")
        filter_start = _pivot_filter_pattern(alias, val_col, kbi_col)
        for m in all_measures:
            m.sql_expr = _rewrite_pivot_filters(
                m.sql_expr, filter_start, alias, pivot_kbi_map
            )


def _pivot_filter_pattern(alias: str, val_col: str, kbi_col: str) -> re.Pattern[str]:
    """The ``SUM(alias.val) FILTER (WHERE alias.kbi = 'CODE' | IN (...))`` pattern."""
    return re.compile(
        rf"SUM\({re.escape(alias)}\.{re.escape(val_col)}\)\s*FILTER\s*\(WHERE\s+"  # a regex over generated SQL, every part re.escape'd — nosemgrep: tmp.databricks.sql-injection.fstring-where
        rf"{re.escape(alias)}\.{re.escape(kbi_col)}\s*"
        rf"(?:=\s*\'(\w+)\'|IN\s*\(([^)]+)\))",
        re.IGNORECASE,
    )


def _rewrite_pivot_filters(
    expr: str | None,
    filter_start: re.Pattern[str],
    alias: str,
    pivot_kbi_map: Mapping[str, str],
) -> str | None:
    """``expr`` with each pivot FILTER replaced by the sum of its pivoted columns."""
    if not expr:
        return expr
    result_parts: list[str] = []
    pos = 0
    for hit in filter_start.finditer(expr):
        result_parts.append(expr[pos : hit.start()])
        result_parts.append(_pivot_replacement(hit, alias, pivot_kbi_map))
        filter_paren = expr.index(
            "(", hit.start() + expr[hit.start() :].upper().find("FILTER") + 6
        )
        depth, j = 1, filter_paren + 1
        while j < len(expr) and depth > 0:
            if expr[j] == "(":
                depth += 1
            elif expr[j] == ")":
                depth -= 1
            j += 1
        pos = j
    result_parts.append(expr[pos:])
    return "".join(result_parts)


def _pivot_replacement(
    hit: re.Match[str], alias: str, pivot_kbi_map: Mapping[str, str]
) -> str:
    """The sum that stands for one matched FILTER: one code, or an IN list of codes."""
    if hit.group(1):  # = 'CODE'
        code = hit.group(1)
        return f'SUM({alias}.{pivot_kbi_map.get(code, f"sc_{code.lower()}")})'
    # IN ('X','Y')
    codes = re.findall(r"'([A-Z0-9]+)'", hit.group(2))
    parts = [f'SUM({alias}.{pivot_kbi_map.get(c, f"sc_{c.lower()}")})' for c in codes]
    inner = " + ".join(parts) if parts else hit.group(0)
    return f"({inner})" if len(parts) > 1 else inner
