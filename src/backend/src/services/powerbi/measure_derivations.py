"""Measure-level derivations for the pipeline config: filter value sets, measure-to-measure
resolutions and in-degree usage counts.

Split out of ``pipeline_config.py``. Loaded standalone too (see ``pipeline_config``), so the
sibling imports mirror its two branches.
"""

from __future__ import annotations

import re

if __package__:
    from .relationship_config import to_snake_case
    from .switch_decomposition import _resolve_referenced_measure_dax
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
    _switch_mod = _load_sibling(
        "kasal_switch_decomposition_cli", "switch_decomposition.py"
    )
    _resolve_referenced_measure_dax = _switch_mod._resolve_referenced_measure_dax

_MEASURE_REF = re.compile(r"\[([^\]]+)\]")


def derive_filter_sets(
    measures: list[dict],
    switch_decomps: dict[str, list[dict]],
) -> dict[str, list[str]]:
    """Extract IN({...}) value lists from DAX and SWITCH branches."""
    filter_sets: dict[str, list[str]] = {}

    # From SWITCH branches (only the per-table decomposition lists are read)
    for decomps in switch_decomps.values():
        for decomp in decomps:
            branches = decomp.get("_detected_branches", [])
            if not branches:
                continue
            var_name = branches[0].get("variable", "")
            if not var_name:
                continue
            set_key = to_snake_case(var_name).upper()
            values = [b["case_value"] for b in branches if b.get("case_value")]
            if values and set_key not in filter_sets:
                filter_sets[set_key] = sorted(set(values))

    # From DAX IN({...}) patterns
    in_pattern = re.compile(r"(\w+)\s+IN\s*\(\s*\{([^}]+)\}\s*\)", re.IGNORECASE)
    for m in measures:
        dax = m.get("expression", "") or ""
        for im in in_pattern.finditer(dax):
            col_name = im.group(1)
            values_str = im.group(2)
            values = [v.strip().strip('"').strip("'") for v in values_str.split(",")]
            set_key = to_snake_case(col_name).upper()
            if values and set_key not in filter_sets:
                filter_sets[set_key] = sorted(set(values))

    return filter_sets


def _measure_resolution(ref: str, matched: dict) -> dict:
    """The resolution entry for a ``[ref]`` that names a known measure."""
    # It's a measure reference — try to transpile its DAX into real
    # SQL (PROP-1). Falls back to a TODO placeholder only when the
    # referenced DAX is not a self-contained aggregate we can resolve.
    matched_dax = matched.get("expression", "") or ""
    resolved = _resolve_referenced_measure_dax(matched_dax)
    snippet = matched_dax[:150] + ("..." if len(matched_dax) > 150 else "")
    table_name = matched.get("table_name", "?")
    if resolved:
        return {
            "base_expr": resolved["base_expr"],
            "base_filters": resolved["base_filters"],
            "_hint": f"Auto-resolved from measure '{ref}' on table '{table_name}'",
        }
    return {
        "base_expr": "TODO: fill SQL expression",
        "base_filters": [],
        "_hint": (f"Matches measure '{ref}' on table '{table_name}' — DAX: {snippet}"),
    }


def derive_measure_resolutions(measures: list[dict]) -> dict[str, dict]:
    """Detect [MeasureRef] patterns in expressions → resolution map."""
    resolutions: dict[str, dict] = {}
    # Build lookup: name → measure
    measure_by_name = {m["measure_name"]: m for m in measures}

    for m in measures:
        dax = m.get("expression", "") or ""
        if not dax:
            continue

        for ref_match in _MEASURE_REF.finditer(dax):
            ref = ref_match.group(1)
            if ref == m["measure_name"]:
                continue  # self-reference
            if ref in resolutions:
                continue

            matched = measure_by_name.get(ref)
            if matched:
                resolutions[ref] = _measure_resolution(ref, matched)

    return resolutions


def derive_measure_usage(measures: list[dict]) -> dict[str, int]:
    """Count how many OTHER measures reference each measure (in-degree).

    Reviewers use this to prioritize gaps: a TODO/untranslatable measure that
    many other measures depend on blocks that many downstream translations, so
    it should be fixed first. This counts measure→measure references only (the
    DAX dependency graph's in-degree) — NOT dashboard/visual usage.

    A ``[Name]`` token counts only when ``Name`` matches a known measure, which
    naturally excludes ``Table[Column]`` refs (same discrimination used by
    ``derive_measure_resolutions``). Self-references are ignored.

    Returns ``{measure_name: referenced_by_count}`` keyed by the ORIGINAL PBI
    measure name, PLUS a snake_case alias for each (same value). The alias lets
    consumers keyed on snaked names resolve the count too — notably
    ``switch_decompositions`` entries, whose ``name`` is ``to_snake_case``'d
    (e.g. ``F_Start_date`` → ``f_start_date``). Without the alias those entries
    can't join to this map. When an original name already IS its own snake form
    the two keys coincide (no duplication).
    """
    measure_names = {m["measure_name"] for m in measures}
    usage: dict[str, int] = {name: 0 for name in measure_names}

    for m in measures:
        name = m["measure_name"]
        dax = m.get("expression", "") or ""
        if not dax:
            continue
        # Count each referenced measure at most once per referencing measure.
        referenced = {
            ref
            for ref in (rm.group(1) for rm in _MEASURE_REF.finditer(dax))
            if ref in measure_names and ref != name
        }
        for ref in referenced:
            usage[ref] += 1

    # Add snake_case aliases so snaked consumers (switch_decompositions) resolve.
    # Never overwrite a real measure name's own count. When two originals snake
    # to the SAME alias, keep the higher count (safest for "highest priority").
    real_names = set(usage.keys())
    for name in list(real_names):
        snake = to_snake_case(name)
        if snake and snake not in real_names:
            usage[snake] = max(usage.get(snake, 0), usage[name])

    return usage
