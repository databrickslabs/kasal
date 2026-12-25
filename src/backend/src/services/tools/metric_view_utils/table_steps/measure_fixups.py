"""Measure fix-ups around the LLM step of the per-table pipeline: the period-dimension and
INT-period window rules (5a), the manual overrides (5a-override), the dependency order of
the untranslatable measures (5b), and the artifact cascade that re-labels measures built
on PBI UI artifacts (5c)."""

from __future__ import annotations

import re
from collections.abc import Sequence

from .. import window_specs
from ..data_classes import TranslationResult
from ..dependency_graph import build_dependency_graph
from .context import TableBuildState, TableProcessorContext

# Keywords that classify a measure as a PBI UI artifact (not a real business measure)
ARTIFACT_SKIP_KEYWORDS = (
    "FORMAT",
    "Color",
    "ISBLANK+BLANK",
    "SELECTEDVALUE+SWITCH",
    "SELECTEDVALUE",
    "DAX expression not available",
    "ISFILTERED",
    "DIVIDE over PBI artifacts",
    "PY/DIVIDE over PBI artifacts",
    "BLANK() placeholder",
    "cross-table",
    "Covered by SWITCH decomposition",
    "Covered on primary table",
)


def period_dim_for(config: dict, group_by_columns: Sequence[str]) -> str:
    """The table's period dimension: the first configured period column it groups by."""
    _PERIOD_DIM_PRIORITY = config.get(
        "period_dim_priority", ["fiscper", "fiscal_year_period", "date_key"]
    )
    return next(
        (d for d in _PERIOD_DIM_PRIORITY if d in group_by_columns),
        "date_key",
    )


def apply_period_dim(state: TableBuildState, ctx: TableProcessorContext) -> str:
    """Step 5a-fix: window order 'date_key' becomes the table's GROUP BY period dim.
    Returns that period dim."""
    period_dim = period_dim_for(ctx.config, state.table_info.group_by_columns)
    if period_dim == "date_key":
        return period_dim
    for m in state.translated:
        for spec in window_specs.specs(m.window_spec):
            if spec.get("order") == "date_key":
                spec["order"] = period_dim
    return period_dim


def drop_int_period_windows(
    state: TableBuildState, ctx: TableProcessorContext, period_dim: str
) -> None:
    """Step 5a-fix2: drop window measures on INT period columns (configurable)."""
    _INT_PERIOD_DIMS = set(
        ctx.config.get("int_period_dims", ["fiscper", "fiscal_year_period"])
    )
    if period_dim not in _INT_PERIOD_DIMS:
        return
    win_translated = []
    for m in state.translated:
        if m.window_spec:
            m.window_spec = None
            m.sql_expr = None
            m.is_translatable = False
            m.skip_reason = f"SAMEPERIODLASTYEAR on INT period column ({period_dim}) — needs DATE type"
            state.untranslatable.append(m)
        else:
            win_translated.append(m)
    state.translated = win_translated


def inject_manual_overrides(state: TableBuildState, ctx: TableProcessorContext) -> None:
    """Step 5a-override: inject manual overrides from the config."""
    manual_overrides = ctx.config.get("manual_overrides", {}).get(state.table_key, [])
    _untranslatable_names = {m.measure_name for m in state.untranslatable}
    for override in manual_overrides:
        override_name = override["name"]
        # Skip if already translated AND not still untranslatable
        # (duplicate measure entries can appear in both lists)
        if (
            override_name in state.base_names
            and override_name not in _untranslatable_names
        ):
            continue
        result = TranslationResult(
            measure_name=override_name,
            original_name=override.get("original_name", override_name),
            sql_expr=override["expr"],
            is_translatable=True,
            skip_reason=override.get("comment", "Manual override"),
            dax_expression="manual override",
            confidence="high",
            category="manual_override",
            window_spec=override.get("window"),
        )
        state.translated.append(result)
        state.base_names.add(override_name)
        # Remove from untranslatable if it was there
        state.untranslatable = [
            m for m in state.untranslatable if m.measure_name != override_name
        ]


def order_untranslatable(state: TableBuildState) -> None:
    """Step 5b prep: the snake_case name of every measure, and the dependency order of
    the untranslatable measures (circular ones are marked with the cycle as the reason).
    """
    for m in state.base_measures + state.translated:
        state.original_to_snake[m.original_name] = m.measure_name

    # Build dependency graph for topological ordering of untranslatable measures
    dep_graph = build_dependency_graph(
        [
            {"measure_name": m.original_name, "dax_expression": m.dax_expression}
            for m in state.untranslatable
        ]
    )
    # Mark cyclic measures as untranslatable with specific reason
    for cycle_group in dep_graph.get("cycles", []):
        cycle_names = set(cycle_group)
        for m in state.untranslatable:
            if m.original_name in cycle_names:
                m.skip_reason = (
                    f"Circular dependency: {' ↔ '.join(sorted(cycle_group)[:3])}"
                )
    # Build topo order lookup for processing priority
    state.topo_priority = {
        name: i for i, name in enumerate(dep_graph.get("topo_order", []))
    }


def reclassify_artifact_cascade(state: TableBuildState) -> None:
    """Step 5c: multi-pass cascade reclassifying DIVIDE / SAMEPERIODLASTYEAR / no-match
    measures whose only references are PBI artifacts as display-only."""
    base_names = state.base_names
    for _cascade_pass in range(5):
        artifact_names = {
            m.original_name
            for m in state.untranslatable
            if any(kw in m.skip_reason for kw in ARTIFACT_SKIP_KEYWORDS)
        }
        changed = 0
        for m in state.untranslatable:
            cascade_skip = (
                "DIVIDE sub-expression" in m.skip_reason
                or "No pattern match" in m.skip_reason
                or "SAMEPERIODLASTYEAR" in m.skip_reason
            )
            if cascade_skip:
                refs = _standalone_refs(m.dax_expression)
                if (
                    refs
                    and all(r in artifact_names or r in base_names for r in refs)
                    and any(r in artifact_names for r in refs)
                ):
                    m.skip_reason = "PY/DIVIDE over PBI artifacts (display-only)"
                    changed += 1
        if changed == 0:
            break


def _standalone_refs(dax_expression: str) -> set[str]:
    """The bracketed references of a DAX expression that are not ``Table[col]`` qualified."""
    refs: set[str] = set()
    for ref_match in re.finditer(r"\[([^\]]+)\]", dax_expression):
        ref_name = ref_match.group(1)
        before = dax_expression[: ref_match.start()].rstrip()
        if before and re.search(r"[\w']$", before):
            continue  # Table[col] or 'Table'[col]
        refs.add(ref_name)
    return refs
