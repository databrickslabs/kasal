"""Step 6c of the per-table pipeline: joins the translated measures reference (``alias.col``)
that the table does not yet join, added from the config's ``join_key_map``."""

from __future__ import annotations

import logging
import re

from ..data_classes import TableInfo
from .context import TableBuildState, TableProcessorContext

logger = logging.getLogger(__name__)


def auto_add_referenced_joins(
    state: TableBuildState, ctx: TableProcessorContext
) -> str:
    """Step 6c: add the joins and curated dimension columns the measures reference.

    Returns the fact's own source table. Each auto-added join uses its own
    dimension source; that value never replaces the view's source."""
    source_table = state.table_info.source_table
    measures = state.translated + state.switch_measures
    if not measures:
        return source_table
    existing_aliases = {j["name"] for j in state.joins}
    join_key_map = ctx.config.get("join_key_map", {})
    for sm in measures:
        if not sm.sql_expr:
            continue
        for alias_match in re.finditer(r"\b(\w+)\.(\w+)", sm.sql_expr):
            alias = alias_match.group(1)
            if alias == "source" or alias in existing_aliases:
                continue
            match = next(
                ((d, jk) for d, jk in join_key_map.items() if jk.get("alias") == alias),
                None,
            )
            if match is None:
                continue
            dim_name, jk = match
            join_source = _resolve_join_source(state, ctx, alias, dim_name, jk)
            if not join_source:
                logger.warning(
                    "[%s] Cannot auto-add join '%s' — no source table found for %s. "
                    "Add 'source_table' to join_key_map['%s'] in config.",
                    state.table_key,
                    alias,
                    dim_name,
                    dim_name,
                )
                continue
            _add_join(state, alias, join_source, jk)
            existing_aliases.add(alias)
    return source_table


def _resolve_join_source(
    state: TableBuildState,
    ctx: TableProcessorContext,
    alias: str,
    dim_name: str,
    jk: dict,
) -> str:
    """The source table of a dimension to join: the M-query table, else the fact's own
    dimension source, else the scan's native SQL, else the config's ``source_table``."""
    dim_info = ctx.mquery_tables.get(dim_name)
    source_table = ""
    if dim_info and dim_info.source_table:
        source_table = dim_info.source_table
    else:
        # Fallback: check fact table's dim_source_tables (from MQuery JOINs)
        source_table = _fact_dim_source(state.table_info, alias, dim_name)
    # Fallback 3: check scan_data for the dimension table
    if not source_table and ctx.scan_data:
        scan_entry = ctx.scan_data.get(dim_name)
        if scan_entry and hasattr(scan_entry, "native_sql"):
            # Extract source table from native SQL
            from_m = re.search(
                r"\bFROM\s+([\w.]+)",
                scan_entry.native_sql,
                re.IGNORECASE,
            )
            if from_m:
                source_table = from_m.group(1)
    # Fallback 4: use source_table from join_key_map config if provided
    if not source_table:
        source_table = jk.get("source_table", "")
    return source_table


def _fact_dim_source(table_info: TableInfo, alias: str, dim_name: str) -> str:
    """The fact table's own dimension source for an alias ("" when it has none)."""
    for fact_alias, fact_src in table_info.dim_source_tables.items():
        if fact_alias.lower() == alias or dim_name.lower() in fact_alias.lower():
            return fact_src
    return ""


def _add_join(state: TableBuildState, alias: str, source_table: str, jk: dict) -> None:
    """Append the join for ``alias`` and its curated dimension columns."""
    join_key = jk.get("join_key", "")
    alt_on = jk.get("alt_join_on", "")
    join_on = (
        alt_on
        if alt_on
        else f'source.{join_key} = {alias}.{jk.get("dim_key", join_key)}'
    )
    state.joins.append(
        {
            "name": alias,
            "source": source_table,
            "join_on": join_on,
        }
    )
    logger.info("[%s] Auto-added join '%s' → %s", state.table_key, alias, source_table)
    # Add curated dim columns as dimensions
    for dc in jk.get("dim_columns", []):
        if isinstance(dc, dict):
            d_name = dc["name"]
            d_expr = f"{alias}.{dc['expr']}"
        else:
            d_name = dc
            d_expr = f"{alias}.{dc}"
        if d_name not in {d["name"] for d in state.dimensions}:
            state.dimensions.append(
                {
                    "name": d_name,
                    "expr": d_expr,
                    "comment": f'{d_name.replace("_", " ").capitalize()} from {alias}',
                }
            )
