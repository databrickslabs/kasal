"""Steps 7b-union, 7c-union, 7c-embed and 7d-embed of the per-table pipeline: the fact joins
that a union-mode or source-embed join folds into the view's source SQL, and the measure
rewrites those joins need (COALESCE over union arms; embedded aggregate columns)."""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable

from ..join_detector import _sanitize_alias
from .context import TableBuildState


def union_arm_joins(fact_joins: list[dict]) -> list[dict]:
    """The fact joins that are union-mode (their rows are unioned into the source)."""
    return [j for j in fact_joins if j.get("_union_mode")]


def embed_joins_of(fact_joins: list[dict]) -> list[dict]:
    """The fact joins whose columns are embedded into the source SQL."""
    return [j for j in fact_joins if j.get("_source_embed")]


def inject_union_arms(state: TableBuildState, union_arms: list[dict]) -> None:
    """Step 7c-union: UNION ALL injection of each union arm into the source SQL."""
    if not (union_arms and state.source_sql):
        return
    for ua in union_arms:
        arm_sql = ua["_union_arm_sql"]
        null_cols = ua["_null_pivot_cols"]
        excl_filter = ua.get("_primary_exclude_filter", "")
        pivot_map = ua.get("_pivot_kbi_map", {})

        wrapped = f"SELECT *, {null_cols}\nFROM (\n{state.source_sql}\n) _primary_source"  # pivot aliases from validated KBI codes — nosemgrep: tmp.databricks.sql-injection.fstring-select
        if excl_filter:
            wrapped += f"\nWHERE {excl_filter}"

        agg_nulls = ", ".join(
            f"CAST(NULL AS DOUBLE) AS {_sanitize_alias(c['name'])}"
            for c in state.table_info.aggregate_columns
        )
        union_arm = f"SELECT *, {agg_nulls}\nFROM (\n{arm_sql}\n) _union_arm"  # aggregate names validated above — nosemgrep: tmp.databricks.sql-injection.fstring-select
        state.source_sql = f"{wrapped}\nUNION ALL\n{union_arm}"

        _append_missing_dimensions(
            state,
            pivot_map.values(),
            lambda col_name: f"Pivot column from union arm ({col_name})",
        )

    state.joins = [j for j in state.joins if not j.get("_union_mode")]


def inject_embed_joins(state: TableBuildState, embed_joins: list[dict]) -> None:
    """Step 7c-embed: source-embed injection (a grain-safe LEFT JOIN of the embedded
    aggregate into the source SQL)."""
    if not (embed_joins and state.source_sql):
        return
    for ej_embed in embed_joins:
        inline_sql = ej_embed["_embed_inline_sql"]
        join_keys = ej_embed["_embed_join_key"]
        embed_cols = ej_embed["_embed_columns"]
        co012_alias = f"_co012_{ej_embed['name']}"

        max_selects = ", ".join(
            f"MAX({co012_alias}.{_sanitize_alias(src_col)}) AS {_sanitize_alias(tgt_col)}"
            for src_col, tgt_col in embed_cols.items()
        )
        on_clause = " AND ".join(
            f"_inner.{_sanitize_alias(k)} = {co012_alias}.{k}" for k in join_keys
        )
        state.source_sql = (
            f"SELECT _inner.*, {max_selects}\n"  # embed columns and join keys validated above — nosemgrep: tmp.databricks.sql-injection.fstring-select
            f"FROM (\n{state.source_sql}\n) _inner\n"
            f"LEFT JOIN (\n{inline_sql}\n) {co012_alias}\n"
            f"  ON {on_clause}\n"
            f"GROUP BY ALL"
        )
        _append_missing_dimensions(
            state,
            embed_cols.values(),
            _constant(f'Embedded from {ej_embed["_pbi_name"]} (grain-safe)'),
        )

    state.joins = [j for j in state.joins if not j.get("_source_embed")]


def rewrite_embedded_measures(state: TableBuildState, embed_joins: list[dict]) -> None:
    """Step 7d-embed: point the measures' aggregates of an embedded join at the embedded
    source column, and drop the pivot FILTER that the embedding replaces."""
    for ej_emb in embed_joins:
        alias_e = ej_emb["name"]
        embed_cols = ej_emb["_embed_columns"]
        fj_cfg = ej_emb.get("_fact_join_config", {})
        col_map = fj_cfg.get("column_map", {})
        _embed_filter_pat = re.compile(
            rf"\s*FILTER\s*\(WHERE\s+{re.escape(alias_e)}\.[^)]+\)",  # a regex over generated SQL, alias re.escape'd — nosemgrep: tmp.databricks.sql-injection.fstring-where
            re.IGNORECASE,
        )
        for src_col, tgt_col in embed_cols.items():
            phys_col = col_map.get(src_col, src_col)
            for m in state.all_measures:
                if m.sql_expr:
                    for agg in ("SUM", "MAX", "MIN", "AVG"):
                        m.sql_expr = m.sql_expr.replace(
                            f"{agg}({alias_e}.{phys_col})",
                            f"SUM(source.{tgt_col})",
                        )
        for m in state.all_measures:
            if m.sql_expr and alias_e in m.sql_expr:
                m.sql_expr = _embed_filter_pat.sub("", m.sql_expr)


def coalesce_union_measures(state: TableBuildState, union_arms: list[dict]) -> None:
    """Step 7b-union: COALESCE rewrite of the measures over union-mode joins, so a union
    arm without the pivoted value sums to zero rather than NULL."""
    for fj_u in union_arms:
        alias_u = fj_u["name"]
        pmap_u = fj_u.get("_pivot_kbi_map", {})
        _src_filter_u = re.compile(
            r"SUM\(source\.(\w+)\)\s*FILTER\s*\(WHERE\s+[^)]+\)",
            re.IGNORECASE,
        )
        for m in state.all_measures:
            if not m.sql_expr:
                continue
            for col in pmap_u.values():
                m.sql_expr = m.sql_expr.replace(
                    f"SUM({alias_u}.{col})",
                    f"COALESCE(SUM(source.{col}), 0)",
                )
            if "COALESCE(SUM(source." in m.sql_expr:
                m.sql_expr = _src_filter_u.sub(
                    lambda hit: f"COALESCE({hit.group(0)}, 0)",
                    m.sql_expr,
                )


def _append_missing_dimensions(
    state: TableBuildState,
    names: Iterable[str],
    comment_for: Callable[[str], str],
) -> None:
    """A dimension ``source.<name>`` for each name the view does not have yet."""
    existing_dim_names = {d["name"] for d in state.dimensions}
    for col_name in names:
        if col_name not in existing_dim_names:
            state.dimensions.append(
                {
                    "name": col_name,
                    "expr": f"source.{col_name}",
                    "comment": comment_for(col_name),
                }
            )
            existing_dim_names.add(col_name)


def _constant(text: str) -> Callable[[str], str]:
    """A comment function that gives the same comment for every column."""
    return lambda _col_name: text
