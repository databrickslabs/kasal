"""The source SQL of a fact table: the inline SQL of its PBI native query when the scan has
none, else the scan's SQL folded through its M transforms, with the columns those
transforms create added as dimensions."""

from __future__ import annotations

import logging
import re

from ..data_classes import ScanTableInfo, TableInfo
from ..m_transform_folder import MTransformFolder
from ..pbi_parameter_resolver import PbiParameterResolver
from ..sql_post_processor import SqlPostProcessor
from ..utils import col_to_readable, spark_sql_compat
from .context import TableBuildState, TableProcessorContext, unflatten_policy

logger = logging.getLogger(__name__)

_AS_NEWLINE = re.compile(r"\bAS\s*\n", re.IGNORECASE)
_AS_SELECT = re.compile(r"\bAS\s+(?=SELECT|WITH)", re.IGNORECASE)
_UNION_ARM_SPLIT = re.compile(r"\bUNION\s+ALL\b|\bUNION\b", re.IGNORECASE)


def resolve_source_sql(state: TableBuildState, ctx: TableProcessorContext) -> None:
    """Source SQL enrichment: the inline SQL of the PBI native query, then the scan's
    folded SQL when the scan has the table (which takes precedence)."""
    inline = _inline_source_sql(state.table_key, state.table_info, ctx)
    if inline is not None:
        state.source_sql = inline
        state.source_filter = ""

    if ctx.scan_data and state.table_key in ctx.scan_data:
        _apply_scan_source(state, ctx, ctx.scan_data[state.table_key])


def _after_as_keyword(raw: str) -> str | None:
    """The text after the first ``AS`` that opens the query (unstripped), or None."""
    match = _AS_NEWLINE.search(raw)
    if match is None:
        match = _AS_SELECT.search(raw)
    return None if match is None else raw[match.end() :]


def _inline_source_sql(
    table_key: str, table_info: TableInfo, ctx: TableProcessorContext
) -> str | None:
    """The fact's inline SQL from its PBI native query, when the scan does not carry the
    table. None when there is none to use."""
    if not table_info.raw_transpiled_sql or table_key in (ctx.scan_data or {}):
        return None
    after = _after_as_keyword(table_info.raw_transpiled_sql)
    if after is None:
        return None
    candidate = after.strip()
    first_kw = candidate.lstrip().split()[0].upper() if candidate.strip() else ""
    if first_kw not in ("SELECT", "WITH"):
        return None
    resolver = PbiParameterResolver(
        parameter_defaults=ctx.config.get("parameter_defaults"),
    )
    candidate = resolver.resolve(candidate)
    _unresolved_src = resolver.find_unresolved_params(candidate)
    if _unresolved_src:
        ctx.filter_warnings.append(
            f"{table_key}: TODO unresolved PBI parameter(s) "
            f"{_unresolved_src} in inline source SQL — supply value(s) "
            f"via parameter_defaults; view may not run until resolved"
        )
    return candidate


def _apply_scan_source(
    state: TableBuildState, ctx: TableProcessorContext, scan_info: ScanTableInfo
) -> None:
    """The scan's SQL, folded, becomes the view's source SQL."""
    final_sql = _fold_scan_sql(state.table_key, state.table_info, scan_info, ctx)
    state.source_sql = final_sql
    state.source_filter = ""  # folded into the inline SQL

    # Flag aggregation tables (Import mode alongside DirectQuery tables)
    if scan_info.storage_mode == "Import":
        ctx.limitations.setdefault("aggregation_warnings", []).append(
            {
                "table": state.table_key,
                "storage_mode": scan_info.storage_mode,
                "warning": "Import-mode table may be an aggregation table. Verify source grain.",
            }
        )

    # Add dimensions for columns created by M transforms (not in native SQL)
    _add_m_column_dimensions(state, ctx, final_sql)


def _fold_scan_sql(
    table_key: str,
    table_info: TableInfo,
    scan_info: ScanTableInfo,
    ctx: TableProcessorContext,
) -> str:
    """The scan's native SQL, parameters resolved and M transforms folded into it. A fold
    that loses UNION arms falls back to the unfolded SQL."""
    base_sql = _scan_base_sql(table_info, scan_info)
    resolver = PbiParameterResolver(
        parameter_defaults=ctx.config.get("parameter_defaults"),
    )
    folder = MTransformFolder()
    post_processor = SqlPostProcessor(
        unflatten_tables=ctx.unflatten_tables,
        unflatten_policy=unflatten_policy(ctx),
        expand_re_version=bool(
            ctx.config.get("parameter_defaults", {}).get("RE_Version_ranges")
        ),
    )
    resolved_sql = resolver.resolve(base_sql)
    # P3: flag PBI params that survived resolution in the scan/native source
    # SQL (e.g. "& CurrencyFilter &", "& RE_Version &" when no
    # parameter_defaults value is configured). Emitting them leaves invalid
    # SQL in `source:` — surface a TODO so the customer supplies the value.
    _unresolved_scan = resolver.find_unresolved_params(resolved_sql)
    if _unresolved_scan:
        ctx.filter_warnings.append(
            f"{table_key}: TODO unresolved PBI parameter(s) "
            f"{_unresolved_scan} in native source SQL — supply value(s) via "
            f"parameter_defaults (CurrencyFilter / RE_Version_ranges); view "
            f"will not run until resolved"
        )
    resolved_sql = spark_sql_compat(resolved_sql)

    # Count UNION arms before folding to detect arm loss
    _pre_fold_arms = len(folder._split_union(resolved_sql))
    final_sql = folder.fold(resolved_sql, scan_info.m_steps, scan_info.pbi_columns)
    _post_fold_arms = len(_UNION_ARM_SPLIT.split(final_sql))
    if _pre_fold_arms > 1 and _post_fold_arms < _pre_fold_arms:
        logger.warning(
            "[%s] UNION arm loss during fold: %d → %d. Falling back to unfolded SQL.",
            table_key,
            _pre_fold_arms,
            _post_fold_arms,
        )
        final_sql = resolved_sql

    final_sql = post_processor.process(final_sql)
    # Normalize mixed-case column aliases to lowercase
    return re.sub(r"\bAS\s+(\w+)", _lowercase_alias, final_sql)


def _scan_base_sql(table_info: TableInfo, scan_info: ScanTableInfo) -> str:
    """The SQL body the scan folds: the query after its ``AS``, else the scan's native SQL."""
    base_sql = ""
    if table_info.raw_transpiled_sql:
        after = _after_as_keyword(table_info.raw_transpiled_sql)
        if after is not None:
            base_sql = after.strip()
    if not base_sql:
        base_sql = scan_info.native_sql
    return base_sql


def _lowercase_alias(m_alias: re.Match[str]) -> str:
    """``AS MixedCase`` becomes ``AS mixedcase``; all-upper and all-lower aliases stay."""
    a = m_alias.group(1)
    return f"AS {a.lower()}" if a != a.upper() and a != a.lower() else m_alias.group(0)


def _add_m_column_dimensions(
    state: TableBuildState, ctx: TableProcessorContext, final_sql: str
) -> None:
    """Dimensions for the plain columns of the first UNION arm that the view lacks."""
    existing_dim_names = {d["name"] for d in state.dimensions}
    first_arm = re.split(r"\bUNION\b", final_sql, maxsplit=1, flags=re.IGNORECASE)[0]
    sel_m = re.match(
        r"\s*SELECT\s+(.*?)\s+FROM\s+", first_arm, re.IGNORECASE | re.DOTALL
    )
    if not sel_m:
        return
    for col_part in MTransformFolder._split_select_columns(sel_m.group(1)):
        col_part = col_part.strip()
        if not col_part or re.match(
            r"^\s*(SUM|AVG|COUNT|MIN|MAX)\s*\(", col_part, re.IGNORECASE
        ):
            continue
        as_m = re.search(r"\bAS\s+(\w+)\s*$", col_part, re.IGNORECASE)
        col_name = as_m.group(1) if as_m else col_part.split(".")[-1].strip()
        col_name = re.sub(r"\W+$", "", col_name)
        if not col_name or col_name == "*":
            continue  # SELECT * or bare expression — skip
        _excl = ctx.dimension_exclusions.get(state.table_key, set())
        if (
            col_name.lower() not in existing_dim_names
            and col_name not in existing_dim_names
            and col_name.lower() not in _excl
        ):
            state.dimensions.append(
                {
                    "name": col_name.lower(),
                    "expr": f"source.{col_name.lower()}",
                    "comment": col_to_readable(col_name),
                }
            )
            existing_dim_names.add(col_name.lower())
