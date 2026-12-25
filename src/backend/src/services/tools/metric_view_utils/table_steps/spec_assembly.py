"""The last steps of the per-table pipeline: the view's comment block, its name, and the
measure-usage counts that the comment and the report read."""

from __future__ import annotations

from ..dependency_graph import build_dependency_graph
from .context import TableBuildState, TableProcessorContext


def view_name_for(table_key: str) -> str:
    """The metric view's name: ``mv_`` and the fact's name without its prefix."""
    return f'mv_{table_key.lower().replace("ft_", "").replace("fact_", "")}'


def build_comment(state: TableBuildState, source_table: str) -> str:
    """The view's comment block: what it was built from, its measure counts, and the
    untranslatable measures, most used first."""
    t_count = len(state.translated)
    sw_count = len(state.switch_measures)
    ic_count = len(state.implicit_measures)
    u_count = len(state.untranslatable)
    table_key = state.table_key
    table_short = table_key.replace("fact_", "").replace("FT_", "").replace("Fact_", "")
    comment_lines = [
        f"{table_short.upper()} — UC Metric View ({table_key})",
        "Auto-generated from MQuery Conversion Report + DAX translation.",
        "",
        f'Source: {source_table.split(".")[-1]}',
        f'Target catalog/schema: {".".join(source_table.split(".")[:2])}',
        "",
        f"{len(state.base_measures)} base measures (from MQuery SUM columns)",
        f"{t_count} DAX-translated measures"
        + (
            f" ({state.cross_table_translated_count} cross-table)"
            if state.cross_table_translated_count
            else ""
        ),
        *([] if sw_count == 0 else [f"{sw_count} SWITCH-decomposed measures"]),
        *(
            []
            if ic_count == 0
            else [
                f"{ic_count} aggregated-column measures (visual-only, no PBI measure)"
            ]
        ),
        f"{u_count} untranslatable DAX measures (documented below)",
    ]

    if state.untranslatable:
        comment_lines.append("")
        comment_lines.append(
            "Untranslatable (sorted by usage — fix high-impact gaps first):"
        )
        for r in sorted(
            state.untranslatable, key=lambda m: m.referenced_by, reverse=True
        ):
            _usage = (
                f" [referenced by {r.referenced_by}"
                f' {"measure" if r.referenced_by == 1 else "measures"}]'
                if r.referenced_by
                else ""
            )
            comment_lines.append(f"  {r.original_name} — {r.skip_reason}{_usage}")
    return "\n".join(comment_lines)


def populate_referenced_by(state: TableBuildState, ctx: TableProcessorContext) -> None:
    """Populate referenced_by (measure→measure in-degree) on every measure.

    Prefer the GLOBAL count from config['measure_usage'] (computed by config-gen
    over the full cross-table measure set). Fall back to a LOCAL graph over this
    table's measures only when the config key is absent (older config) — note
    the local fallback is table-scoped and can undercount cross-table refs.
    """
    _measure_usage = (ctx.config or {}).get("measure_usage") or {}
    if not _measure_usage:
        _local_graph = build_dependency_graph(
            [
                {"measure_name": m.original_name, "dax_expression": m.dax_expression}
                for m in (state.all_measures + state.untranslatable)
            ]
        )
        _rev = _local_graph.get("reverse_adjacency", {})
        _measure_usage = {name: len(deps) for name, deps in _rev.items()}
    for m in state.all_measures + state.untranslatable:
        m.referenced_by = _measure_usage.get(m.original_name, 0)
