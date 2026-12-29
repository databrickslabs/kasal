"""The keys of the pipeline config a reviewer must fill in, seeded with TODO markers.

Split out of ``pipeline_config.py``: the fact tables of the model and the fact-join-map
skeleton, the budget-suffix and CWC-filter-column heuristics, and the manual-override
skeleton for measures too complex to translate. ``pipeline_config`` re-exports the names its
callers use. Loaded standalone too (see ``pipeline_config``), so the sibling import mirrors
its two branches.
"""

from __future__ import annotations

import re
from collections import defaultdict

if __package__:
    from .relationship_config import to_snake_case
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

    _relationship_mod = _load_sibling(
        "kasal_relationship_config_cli", "relationship_config.py"
    )
    to_snake_case = _relationship_mod.to_snake_case


def human_input_keys(
    measures: list[dict],
    admin_tables: dict[str, dict],
    switch_decomps: dict[str, list[dict]],
) -> dict[str, object]:
    """Config keys 21 – 26: the keys a reviewer must fill in, seeded with TODO markers or
    heuristic guesses."""
    # 21. percentage_multiplier_patterns
    return {
        "percentage_multiplier_patterns": [
            "TODO: regex for measures needing *100 (e.g., turnover(?!.*_bp$))"
        ],
        # 22. budget_suffix
        "budget_suffix": _detect_budget_suffix(measures),
        # 23. cwc_filter_column
        "cwc_filter_column": _detect_cwc_filter_column(measures, admin_tables),
        # 24. switch_join_alias
        "switch_join_alias": (
            "TODO: SWITCH decomposition join alias" if switch_decomps else None
        ),
        # 25. switch_join_col
        "switch_join_col": (
            "TODO: SWITCH decomposition join column" if switch_decomps else None
        ),
        # 26. manual_overrides
        "manual_overrides": _build_manual_overrides_skeleton(
            _find_complex_measures(measures)
        ),
    }


def _identify_fact_tables(
    relationships: list[dict],
    admin_tables: dict[str, dict],
) -> set[str]:
    """Identify fact tables (appear on 'many' side of relationships)."""
    facts: set[str] = set()
    for rel in relationships:
        from_card = str(rel.get("from_cardinality", "")).lower()
        to_card = str(rel.get("to_cardinality", "")).lower()

        if "many" in from_card:
            facts.add(rel["from_table"])
        if "many" in to_card:
            facts.add(rel["to_table"])

    return facts


def _build_fact_join_map_skeleton(
    fact_tables: set[str],
    relationships: list[dict],
    measures: list[dict],
) -> dict[str, dict]:
    """Build fact_join_map with TODO markers for grain decisions."""
    fact_join_map: dict[str, dict] = {}

    # Find which dim tables each fact connects to
    fact_dims: dict[str, list[str]] = defaultdict(list)
    for rel in relationships:
        from_card = str(rel.get("from_cardinality", "")).lower()
        to_card = str(rel.get("to_cardinality", "")).lower()

        if "many" in to_card and "one" in from_card:
            fact_dims[rel["to_table"]].append(rel["from_table"])
        elif "many" in from_card and "one" in to_card:
            fact_dims[rel["from_table"]].append(rel["to_table"])

    # Find measures per fact table
    fact_measures: dict[str, list[str]] = defaultdict(list)
    for m in measures:
        table = m.get("table_name", "")
        if table in fact_tables:
            fact_measures[table].append(m["measure_name"])

    for fact in sorted(fact_tables):
        dims = fact_dims.get(fact, [])
        ms = fact_measures.get(fact, [])
        fact_join_map[fact] = {
            "alias": to_snake_case(fact),
            "join_key": (
                f"TODO: grain decision — {fact} connects to dims "
                f"[{', '.join(dims[:5])}], has measures "
                f"[{', '.join(ms[:5])}]"
            ),
        }

    return fact_join_map


def _detect_budget_suffix(measures: list[dict]) -> str:
    """Heuristic: look for BP/RE/FC suffixes in measure names."""
    bp_count = 0
    re_count = 0
    fc_count = 0

    for m in measures:
        name = m.get("measure_name", "").upper()
        dax = (m.get("expression", "") or "").upper()
        if "_BP" in name or "B000" in dax or "BUDGET" in name:
            bp_count += 1
        if "_RE" in name or "'RE'" in dax:
            re_count += 1
        if "_FC" in name or "FORECAST" in name:
            fc_count += 1

    if bp_count > 0:
        return "_bp"
    if re_count > 0:
        return "_re"
    if fc_count > 0:
        return "_fc"
    return "TODO: budget variant suffix (e.g., _bp, _re, _fc)"


def _detect_cwc_filter_column(
    measures: list[dict],
    admin_tables: dict[str, dict],
) -> str:
    """Heuristic: look for CWC or work-center-type filter columns."""
    # Check measure DAX for common filter patterns
    for m in measures:
        dax = m.get("expression", "") or ""
        # Look for cwc_type, wc_type, bic_cwc_type patterns
        cwc_match = re.search(r"(\w*cwc[_\s]*type\w*)", dax, re.IGNORECASE)
        if cwc_match:
            return to_snake_case(cwc_match.group(1))

    # Check admin tables for columns matching CWC pattern
    for tbl in admin_tables.values():
        for col in tbl.get("columns", []):
            name = col["name"].lower()
            if "cwc" in name and "type" in name:
                return to_snake_case(col["name"])

    return "TODO: CWC filter column if applicable"


def _find_complex_measures(measures: list[dict]) -> list[dict]:
    """Identify measures too complex for auto-translation (need manual override)."""
    complex_measures: list[dict] = []

    complex_patterns = [
        r"CALCULATE\s*\(",
        r"FILTER\s*\(\s*ALL",
        r"SUMX\s*\(",
        r"RANKX\s*\(",
        r"TOPN\s*\(",
        r"EARLIER\s*\(",
        r"USERELATIONSHIP\s*\(",
        r"CROSSJOIN\s*\(",
    ]
    complex_re = re.compile("|".join(complex_patterns), re.IGNORECASE)

    for m in measures:
        dax = m.get("expression", "") or ""
        if not dax:
            continue
        if complex_re.search(dax):
            complex_measures.append(m)

    return complex_measures


def _build_manual_overrides_skeleton(
    complex_measures: list[dict],
) -> dict[str, list[dict]]:
    """Build manual_overrides with TODO markers for complex measures."""
    overrides: dict[str, list[dict]] = defaultdict(list)

    for m in complex_measures:
        table = m.get("table_name", "unknown")
        dax = m.get("expression", "") or ""
        snippet = dax[:200] + ("..." if len(dax) > 200 else "")
        overrides[table].append(
            {
                "name": to_snake_case(m["measure_name"]),
                "expr": f"TODO: complex measure '{m['measure_name']}' — DAX: {snippet}",
                "comment": m.get("description", "") or m["measure_name"],
            }
        )

    return dict(overrides)
