"""The fact-table block the LLM reads for a table's measures: the table's columns, its
group-by columns, the joined aliases it may reference, and its static filters."""

from __future__ import annotations

from ..data_classes import TableInfo
from ..llm_answer_checks import column_line, table_columns
from ..slicer_parameter_text import with_parameter_lines
from .context import TableProcessorContext


def source_column_names(table_info: TableInfo) -> list[str]:
    """The fact's source column names (its aggregate columns), empty names dropped."""
    names = (
        c.get("source_col") or c.get("name")
        for c in (table_info.aggregate_columns or [])
    )
    return [n for n in names if n]


def llm_context(
    ctx: TableProcessorContext,
    table_key: str,
    table_info: TableInfo,
    source_table: str | None,
    joins: list[dict],
) -> str:
    """``fact_table_context`` with the fact's real view columns, when the run knows them,
    and the view's selector parameters."""
    return with_parameter_lines(
        fact_table_context(
            table_info,
            source_table,
            joins,
            ctx.source_columns.get(table_key),
            table_columns(table_info),
        ),
        ctx.slicer_parameters,
    )


def fact_table_context(
    table_info: TableInfo,
    source_table: str | None,
    joins: list[dict],
    view_columns: list[str] | None = None,
    known_columns: list[str] | None = None,
) -> str:
    """The fact-table block the LLM reads for a table's measures: its source columns,
    group-by columns, joined aliases and static filters. Built once per table.
    ``view_columns``: the deployed source view's real columns, when they are known."""
    ctx_lines = [f"- source table: {source_table or '(unknown)'}"]
    ctx_lines.extend(_column_lines(table_info, view_columns, known_columns))
    if table_info.group_by_columns:
        ctx_lines.append(
            f"- dimension / group-by columns: {', '.join(table_info.group_by_columns[:60])}"
        )
    # Joined dimensions the LLM may reference as alias.<col>. Source these from
    # the AUTHORITATIVE `joins` list (DAX-detected + relationship-enrichment +
    # fact joins, Step 3) — NOT just table_info.dim_source_tables, which carries
    # only MQuery-embedded joins and omitted the enrichment joins, causing the
    # LLM to (correctly, given its context) report "missing join to Dim_X" for
    # measures whose dim join WAS in fact declared on the emitted spec.
    # Show ONLY the alias (never the physical table name): the alias is the
    # single valid namespace in the emitted view, and the DAX dim name maps to
    # it by lowercase (Dim_Wkctr → dim_wkctr). Displaying "alias → table" led
    # the LLM to reference the physical table name instead of the alias.
    join_aliases = _join_alias_names(joins, table_info)
    if join_aliases:
        ctx_lines.append(
            "- joined dimensions (reference columns as ALIAS.<col> using EXACTLY "
            "these aliases; a DAX filter on a dim table maps to its alias, "
            "e.g. Dim_Wkctr[x] → dim_wkctr.x): "
            f"{', '.join(join_aliases[:30])}"
        )
    if getattr(table_info, "static_filters", None):
        ctx_lines.append(
            f"- table-level filters already applied: {'; '.join(table_info.static_filters[:10])}"
        )
    return "\n".join(ctx_lines)


def _column_lines(
    table_info: TableInfo,
    view_columns: list[str] | None,
    known_columns: list[str] | None,
) -> list[str]:
    """The column lines: the view's real columns when known, else the fact's source
    columns; then the query's select list (llm_answer_checks) when no view is known."""
    lines: list[str] = []
    agg_cols = source_column_names(table_info)
    if view_columns:  # the Power Query's inner names are not columns of the view
        lines.append(
            "- columns of the source view (the ONLY names valid as source.<col>): "
            + ", ".join(sorted(set(view_columns))[:200])
        )
    elif agg_cols:
        lines.append(
            f"- fact source columns (use as source.<col>): {', '.join(sorted(set(agg_cols))[:60])}"
        )
    if not view_columns and known_columns:  # the query's select list
        lines.append(column_line(known_columns))
    return lines


def _join_alias_names(joins: list[dict], table_info: TableInfo) -> list[str]:
    """The joined aliases, in order: the authoritative joins first, then the fact's own
    dimension sources; each alias once."""
    names: list[str] = []
    seen: set[str] = set()
    for j in joins:
        nm = j.get("name")
        if nm and nm not in seen:
            seen.add(nm)
            names.append(nm)
    for alias in getattr(table_info, "dim_source_tables", None) or {}:
        if alias not in seen:
            seen.add(alias)
            names.append(alias)
    return names
