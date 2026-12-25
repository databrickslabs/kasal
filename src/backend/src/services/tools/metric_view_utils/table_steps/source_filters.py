"""The view-level source filter of a fact table: its static filters screened against the
columns the view has (Source filter validation), and the exclusion predicates that recur
across its DAX measures, lifted to the view (PROP-5)."""

from __future__ import annotations

import re

from ..data_classes import TableInfo
from ..dax_condition_sql import _sql_str_literal
from ..pbi_parameter_resolver import PbiParameterResolver
from ..utils import to_snake_case
from .context import TableBuildState, TableProcessorContext

_CTE_ARTIFACT_COLS = {"row_num", "rn", "row_number"}

_SQL_KEYWORDS = {
    "AND",
    "OR",
    "NOT",
    "IN",
    "IS",
    "NULL",
    "BETWEEN",
    "LIKE",
    "TRUE",
    "FALSE",
    "CURRENT_DATE",
    "CAST",
    "AS",
    "INT",
    "SELECT",
    "FROM",
    "WHERE",
    "HAVING",
    "GROUP",
    "BY",
    "ORDER",
    "LIMIT",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "EXISTS",
}


def validate_static_filters(
    table_key: str, table_info: TableInfo, ctx: TableProcessorContext
) -> str:
    """The table's static filters that the view can carry, joined with AND. A filter with
    an unresolved PBI parameter, a CTE artifact column or an unknown column is dropped
    with a warning (never emitted as invalid SQL)."""
    if not table_info.static_filters:
        return ""
    known_cols = _known_filter_columns(table_info)
    valid_filters = _screen_static_filters(table_key, table_info, ctx, known_cols)
    return " AND ".join(valid_filters)


def _known_filter_columns(table_info: TableInfo) -> set[str]:
    """The columns a static filter may reference: the table's groups, aggregates, calculated
    columns, and the aliases its SQL defines."""
    known_cols = set(table_info.group_by_columns)
    known_cols.update(c["name"] for c in table_info.aggregate_columns)
    known_cols.update(c.get("source_col", "") for c in table_info.aggregate_columns)
    known_cols.update(c["name"] for c in table_info.calculated_columns)
    for col_m in re.finditer(
        r"\b(\w+)\s+AS\s+`?(\w+)`?", table_info.full_sql, re.IGNORECASE
    ):
        known_cols.add(col_m.group(2))
    return known_cols


def _screen_static_filters(
    table_key: str,
    table_info: TableInfo,
    ctx: TableProcessorContext,
    known_cols: set[str],
) -> list[str]:
    """Each static filter, resolved and checked; the valid ones are returned in order."""
    _param_resolver = PbiParameterResolver(
        parameter_defaults=ctx.config.get("parameter_defaults"),
    )
    valid_filters = []
    for filt in table_info.static_filters:
        # P3: resolve known PBI params, then flag any that remain. An
        # unresolved param (e.g. "& FiscperFilter &") must NOT be emitted as
        # SQL — it's invalid. Drop the filter and surface it as a TODO so the
        # customer supplies the value, rather than shipping broken SQL.
        filt = _param_resolver.resolve(filt)
        _unresolved = _param_resolver.find_unresolved_params(filt)
        if _unresolved:
            ctx.filter_warnings.append(
                f"{table_key}: TODO unresolved PBI parameter(s) "
                f'{_unresolved} in filter "{filt}" — dropped from SQL; '
                f"supply value(s) via parameter_defaults to re-enable"
            )
            continue
        problem = _filter_problem(filt, known_cols)
        if problem is not None:
            ctx.filter_warnings.append(f"{table_key}: {problem}")
            continue
        valid_filters.append(filt)
    return valid_filters


def _filter_problem(filt: str, known_cols: set[str]) -> str | None:
    """Why a resolved static filter cannot be emitted, or None when it can."""
    ref_cols = set(re.findall(r"\bsource\.(\w+)", filt))
    bare_cols = set(re.findall(r"\b(\w+)\s*(?:=|<>|!=|IN\b|<|>|<=|>=)", filt))
    all_ref_cols = ref_cols | bare_cols
    if all_ref_cols & _CTE_ARTIFACT_COLS:
        return f'dropped filter "{filt}" — CTE artifact column: {all_ref_cols & _CTE_ARTIFACT_COLS}'
    if known_cols and ref_cols and not ref_cols.issubset(known_cols):
        unknown = ref_cols - known_cols
        return f'dropped filter "{filt}" — unknown columns: {unknown}'
    real_bare = {
        c for c in bare_cols if c.upper() not in _SQL_KEYWORDS and not c.isdigit()
    }
    unknown_bare = real_bare - known_cols - _CTE_ARTIFACT_COLS
    if unknown_bare:
        return f'dropped filter "{filt}" — unknown bare columns: {unknown_bare}'
    return None


def lift_common_exclusions(state: TableBuildState, ctx: TableProcessorContext) -> str:
    """PROP-5: lift recurring DAX exclusion predicates to the view filter.

    The GT applies exclusions like comp_code NOT IN ('0403','0550','0307') at the
    view level; in the DAX these appear per-measure as FILTER(dim, col<>'0307').
    Exclusion predicates on a SOURCE column shared across most measures are added
    once to the source filter (default on; disable via lift_common_exclusions).
    Returns the source filter, with the lifted predicates."""
    source_filter = state.source_filter
    table_info = state.table_info
    if not (ctx.config.get("lift_common_exclusions", True) and state.dax_measures):
        return source_filter
    known_source_cols = set(table_info.group_by_columns)
    known_source_cols.update(c["name"] for c in table_info.aggregate_columns)
    known_source_cols.update(
        c.get("source_col", "") for c in table_info.aggregate_columns
    )
    lifted = detect_common_exclusions(state.dax_measures, known_source_cols)
    if lifted:
        existing = [source_filter] if source_filter else []
        source_filter = " AND ".join(existing + lifted)
        ctx.filter_warnings.append(
            f"{state.table_key}: lifted {len(lifted)} common exclusion filter(s) "
            f"to view level: {lifted}"
        )
    return source_filter


def detect_common_exclusions(dax_measures: list[dict], source_cols: set) -> list[str]:
    """PROP-5: find exclusion predicates shared across most measures' DAX and
    return them as SQL filter clauses to lift to the view level.

    Matches ``Table[col] <> <val>`` and ``NOT Table[col] IN {..}`` on a column that
    is present on the fact source. Only predicates appearing in ≥50% of measures
    that carry DAX are lifted (a one-off filter belongs on its measure, not the
    whole view). Each value from the DAX is written as an escaped SQL string literal.
    """
    # col -> set of normalized exclusion predicates -> count
    counts: dict[str, int] = {}
    predicate_sql: dict[str, str] = {}
    n_with_dax = 0
    _ne = re.compile(r"""(?:'[^']+'|\w+)\[(\w+)\]\s*<>\s*("?[\w./-]+"?|'[^']*')""")
    _notin = re.compile(
        r"""NOT\s+(?:'[^']+'|\w+)\[(\w+)\]\s+IN\s*[\{(]([^})]+)[\})]""", re.IGNORECASE
    )
    for m in dax_measures:
        dax = m.get("dax_expression", "") or ""
        if not dax.strip():
            continue
        n_with_dax += 1
        seen_here: set[str] = set()
        for fm in _ne.finditer(dax):
            col = to_snake_case(fm.group(1))
            if col not in source_cols:
                continue
            val = fm.group(2).strip().strip('"')
            val = _sql_str_literal(val[1:-1] if val[:1] == val[-1:] == "'" else val)
            key = f"{col} <> {val}"
            predicate_sql[key] = f"source.{col} <> {val}"
            seen_here.add(key)
        for fm in _notin.finditer(dax):
            col = to_snake_case(fm.group(1))
            if col not in source_cols:
                continue
            raw_vals = re.findall(r'"([^"]*)"|\'([^\']*)\'|([\w./-]+)', fm.group(2))
            vals = [
                _sql_str_literal((a or b or c).strip())
                for a, b, c in raw_vals
                if (a or b or c).strip()
            ]
            if not vals:
                continue
            key = f'{col} NOT IN ({",".join(sorted(vals))})'
            predicate_sql[key] = f'source.{col} NOT IN ({", ".join(vals)})'
            seen_here.add(key)
        for k in seen_here:
            counts[k] = counts.get(k, 0) + 1
    if n_with_dax == 0:
        return []
    threshold = max(2, n_with_dax // 2)  # ≥50% of DAX-carrying measures (min 2)
    return [predicate_sql[k] for k, c in counts.items() if c >= threshold]
