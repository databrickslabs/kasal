"""Table processor — the per-table translation pipeline (Pass 1, Pass 2, overrides,
SWITCH decomposition, source SQL enrichment, union/embed injection).

``process_table`` is the outline; each step lives in ``table_steps/``. The names this
module defined before the split are re-exported here, so existing imports still hold.
"""

from __future__ import annotations

import logging
from typing import Any

from . import approximations
from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .implicit_column_builder import build_implicit_measures
from .llm_answer_checks import known_names
from .measure_arithmetic import resolve_measure_arithmetic
from .table_steps.context import (
    TableBuildState,
    TableProcessorContext,
    unflatten_policy,
)
from .table_steps.join_autoadd import auto_add_referenced_joins
from .table_steps.llm_batch import (
    apply_llm_results,
    authoritative_switch_names,
    select_llm_batch,
)
from .table_steps.llm_context import fact_table_context as _fact_table_context
from .table_steps.llm_context import llm_context as _llm_context
from .table_steps.llm_context import source_column_names as _source_column_names
from .table_steps.measure_fixups import (
    ARTIFACT_SKIP_KEYWORDS as _ARTIFACT_SKIP_KEYWORDS,
)
from .table_steps.measure_fixups import (
    apply_period_dim,
    drop_int_period_windows,
    inject_manual_overrides,
    order_untranslatable,
    reclassify_artifact_cascade,
)
from .table_steps.measure_routing import expand_calculation_groups
from .table_steps.measure_routing import route_dax_measures as _route_dax_measures
from .table_steps.measure_routing import route_step
from .table_steps.pivot_filters import rewrite_pivot_filters
from .table_steps.source_filters import (
    detect_common_exclusions as _detect_common_exclusions,
)
from .table_steps.source_filters import (
    lift_common_exclusions,
    validate_static_filters,
)
from .table_steps.source_sql import resolve_source_sql
from .table_steps.spec_assembly import (
    build_comment,
    populate_referenced_by,
    view_name_for,
)
from .table_steps.switch_decomposition import (
    _IDENTITY_RATIO,
    _keep_switch,
    apply_switch_step,
)
from .table_steps.switch_decomposition import drop_switch_stubs as _drop_switch_stubs
from .table_steps.switch_decomposition import (
    is_real_switch_decomp as _is_real_switch_decomp,
)
from .table_steps.union_embed import (
    coalesce_union_measures,
    embed_joins_of,
    inject_embed_joins,
    inject_union_arms,
    rewrite_embedded_measures,
    union_arm_joins,
)
from .table_structure import build_table_structure
from .table_unflatten import UnflattenPolicy
from .utils import run_async

logger = logging.getLogger(__name__)

__all__ = [
    "TableProcessorContext",
    "expand_calculation_groups",
    "process_table",
    "_ARTIFACT_SKIP_KEYWORDS",
    "_IDENTITY_RATIO",
    "_detect_common_exclusions",
    "_drop_switch_stubs",
    "_fact_table_context",
    "_is_real_switch_decomp",
    "_keep_switch",
    "_llm_context",
    "_llm_fallback_step",
    "_route_dax_measures",
    "_source_column_names",
    "_unflatten_policy",
]


def _unflatten_policy(ctx: TableProcessorContext) -> UnflattenPolicy:
    """The run's unflatten policy; one from the flag and the config when none was given."""
    return unflatten_policy(ctx)


def _llm_fallback_step(
    ctx: TableProcessorContext,
    table_key: str,
    table_info: TableInfo,
    joins: list[dict],
    translated: list[TranslationResult],
    untranslatable: list[TranslationResult],
    base_names: set[str],
    original_to_snake: dict[str, str],
    _topo_priority: dict[str, int],
) -> tuple[list[TranslationResult], list[TranslationResult]]:
    """Step 5d: offer every measure that has no valid translation to the LLM (opt-in,
    ``use_llm_fallback``). Returns ``(translated, untranslatable)``; ``base_names`` and
    ``original_to_snake`` are updated in place with what the LLM translated.

    "No valid translation" is what the rules and their guards left: a measure no rule
    matched, and a measure whose rule SQL the guards rejected (``_route_dax_measures``,
    ``measure_arithmetic``). The LLM's answer passes the same guards before it counts
    (``dax_llm_fallback._apply_parsed``), and the pipeline checks the finished view again.
    """
    if not (ctx.llm_config and ctx.llm_config.get("use_llm_fallback")):
        return translated, untranslatable
    source_table = table_info.source_table
    from .dax_llm_fallback import translate_batch_with_llm

    # Precedence: a SWITCH decomposition with real SQL (Step 6) wins over a best-effort
    # LLM attempt, so those measures are not offered (see authoritative_switch_names).
    _llm_batch = select_llm_batch(
        untranslatable,
        authoritative_switch_names(ctx.config, table_key),
        ctx.llm_held,
    )

    _table_context = _llm_context(ctx, table_key, table_info, source_table, joins)
    _agg_cols: list[str] = _source_column_names(table_info)

    try:
        llm_results = run_async(
            translate_batch_with_llm(
                measures=_llm_batch,
                table_key=table_key,
                base_names=base_names,
                original_to_snake=original_to_snake,
                view_columns=frozenset(c.lower() for c in _agg_cols),
                # The names an answer may read: a name that is no column of the fact or of
                # a join, and no measure or parameter of the view, is refused.
                known_names=known_names(
                    table_key,
                    joins,
                    ctx.mquery_tables,
                    ctx.source_columns,
                    [
                        *base_names,
                        *(m.measure_name for m in [*translated, *untranslatable]),
                        *(str(p.get("name") or "") for p in ctx.slicer_parameters),
                    ],
                ).with_measure_sql(
                    # The rules' SQL of each translated measure: a reference keeps its filters.
                    {m.original_name: m.sql_expr for m in translated if m.sql_expr}
                ),
                # The DAX of the view's measures, for the one-level reference rule: a
                # measure a referenced measure reads is a legitimate MEASURE() target.
                measure_dax={
                    m.original_name: m.dax_expression
                    for m in [*translated, *untranslatable]
                    if m.dax_expression
                },
                model=ctx.llm_config.get("llm_model", "databricks-claude-sonnet-4-5"),
                # Feed the dependency-graph topo order so a dependent measure
                # lands in a later concurrency chunk than the measure it
                # references — its MEASURE() ref resolves (Step 3.9).
                topo_priority=_topo_priority,
                # Fact-table schema/join context so the LLM uses real column
                # and alias names instead of guessing.
                table_context=_table_context,
                # Reconciliation feedback from a prior iterative-loop cycle:
                # {original_measure_name -> mismatch hint}. Absent on the first
                # pass and in non-iterative runs.
                feedback=(ctx.llm_config or {}).get("refinement_feedback_by_measure"),
                # Optional customer-supplied domain context (vocabulary,
                # business rules, fiscal-calendar quirks). Same for every
                # measure on the table, so it rides the per-batch prompt.
                domain_context=(ctx.llm_config or {}).get("domain_context", ""),
                # Time-intelligence is only translated when reconciliation is
                # active to validate it; otherwise the model declines it (no
                # unvalidated prior-year/YTD math).
                time_intel_enabled=bool(
                    (ctx.llm_config or {}).get("reconciliation_active")
                ),
                approximate=approximations.round_scope(ctx.config),
            )
        )
        untranslatable = apply_llm_results(
            llm_results,
            translated,
            untranslatable,
            base_names,
            original_to_snake,
            table_key,
        )
    except Exception as e:
        logger.warning(f"[DAX_LLM] LLM fallback failed for {table_key}: {e}")
        # Fail-open: LLM errors never block measures
    return translated, untranslatable


def process_table(
    table_key: str,
    table_info: TableInfo,
    dax_measures: list[dict],
    ctx: TableProcessorContext,
    *,
    build_switch_measure_fn: Any,
    resolve_var_chain_fn: Any,
    extract_divide_args_fn: Any,
    clean_unresolved_vars_fn: Any,
    validate_filter_consistency_fn: Any,
) -> MetricViewSpec:
    """Process a single fact table through the translation pipeline.

    Returns a MetricViewSpec.
    """
    # ── Steps 1-4: base measures, dimensions, joins (table_structure.py) ──
    structure = build_table_structure(
        table_key,
        table_info,
        dax_measures,
        translator=ctx.translator,
        join_detector=ctx.join_detector,
        enrichment_joins=ctx.enrichment_joins,
        inactive_rels=ctx.inactive_rels,
        mquery_tables=ctx.mquery_tables,
        inner_dim_joins=ctx.inner_dim_joins,
        dimension_exclusions=ctx.dimension_exclusions,
    )
    state = TableBuildState(
        table_key=table_key,
        table_info=table_info,
        dax_measures=dax_measures,
        base_measures=structure.base_measures,
        base_names=structure.base_names,
        dimensions=structure.dimensions,
        joins=structure.joins,
        fact_joins=structure.fact_joins,
    )

    # ── Step 5: Translate DAX measures (pass fact_joins for cross-table resolution)
    # Set fact joins on translator for cross-table resolution
    ctx.translator.set_fact_joins(state.fact_joins)
    route_step(state, ctx, clean_unresolved_vars_fn)
    period_dim = apply_period_dim(state, ctx)  # 5a-fix
    drop_int_period_windows(state, ctx, period_dim)  # 5a-fix2
    inject_manual_overrides(state, ctx)  # 5a-override

    # ── Step 5b: Pass 2 — measure arithmetic: [A]-[B] -> MEASURE() refs
    order_untranslatable(state)
    state.translated, state.untranslatable = resolve_measure_arithmetic(
        state.translated,
        state.untranslatable,
        state.base_names,
        state.original_to_snake,
        state.topo_priority,
        resolve_var_chain_fn=resolve_var_chain_fn,
        extract_divide_args_fn=extract_divide_args_fn,
    )

    # ── Step 5d: LLM fallback for remaining untranslatable measures (opt-in) ──
    state.translated, state.untranslatable = _llm_fallback_step(
        ctx,
        table_key,
        table_info,
        state.joins,
        state.translated,
        state.untranslatable,
        state.base_names,
        state.original_to_snake,
        state.topo_priority,
    )

    # ── Step 5c: Multi-pass cascade — reclassify DIVIDE/SAMEPERIODLASTYEAR/No-match
    reclassify_artifact_cascade(state)

    # ── Step 6: SWITCH decomposition ──────────────────────────────────
    apply_switch_step(state, ctx, build_switch_measure_fn)

    # ── Step 6b-late: arithmetic over measures the LLM, SWITCH or prior-year pass
    # translated after Step 5b (a measure the LLM declined only because its base was not
    # in the list yet).
    state.translated, state.untranslatable = resolve_measure_arithmetic(
        state.translated,
        state.untranslatable,
        state.base_names,
        state.original_to_snake,
        state.topo_priority,
        resolve_var_chain_fn=resolve_var_chain_fn,
        extract_divide_args_fn=extract_divide_args_fn,
    )

    # ── Step 6c: Auto-add joins referenced by SWITCH/DAX measures ──────
    source_table = auto_add_referenced_joins(state, ctx)

    # Step 6d: implicit visual-column measures (see implicit_column_builder.py).
    state.implicit_measures = build_implicit_measures(
        ctx.config.get("implicit_column_measures", {}).get(table_key, []),
        state.base_names,
    )

    # ── Step 7: Merge: base + DAX translated + SWITCH decomposed + implicit ──
    state.all_measures = (
        state.base_measures
        + state.translated
        + state.switch_measures
        + state.implicit_measures
    )
    # Expand calculation groups if configured (Agent 8)
    calc_expanded = expand_calculation_groups(
        state.base_measures, ctx.calc_groups, ctx.limitations
    )
    if calc_expanded:
        state.all_measures.extend(calc_expanded)

    # ── Step 7a: Rewrite cross-fact FILTER expressions for pivoted joins.
    rewrite_pivot_filters(state.fact_joins, state.all_measures)

    # ── Step 7b: Validate filter consistency ──────────────────────────
    fc_warnings = validate_filter_consistency_fn(state.all_measures)
    if fc_warnings:
        ctx.filter_warnings.extend([f"{table_key}: {w}" for w in fc_warnings])

    # ── Source filter validation, then PROP-5 lift of recurring exclusions ──
    state.source_filter = validate_static_filters(table_key, table_info, ctx)
    state.source_filter = lift_common_exclusions(state, ctx)

    # ── Source SQL enrichment: inline SQL from PBI native queries ─────
    resolve_source_sql(state, ctx)

    # ── Step 7c-union: UNION ALL injection; 7c-embed: source-embed injection ──
    union_arms = union_arm_joins(state.fact_joins)
    inject_union_arms(state, union_arms)
    embed_joins = embed_joins_of(state.fact_joins)
    inject_embed_joins(state, embed_joins)

    # ── Step 7d-embed: rewrite measure expressions for embedded joins ─
    rewrite_embedded_measures(state, embed_joins)

    # ── Step 7b-union: COALESCE rewrite for union-mode joins ──────────
    coalesce_union_measures(state, union_arms)

    # ── Step 7e: Unflatten join source table names ────────────────────
    # Only where the rebuilt table is known to exist (table_unflatten).
    if ctx.unflatten_tables and state.joins:
        policy = unflatten_policy(ctx)
        for j in state.joins:
            j["source"] = policy.rebuild(str(j.get("source", "")))

    # ── Build comment block, then the measure-usage counts it reads ──────
    comment = build_comment(state, source_table)
    view_name = view_name_for(table_key)
    populate_referenced_by(state, ctx)

    return MetricViewSpec(
        fact_table_key=table_key,
        source_table=source_table,
        view_name=view_name,
        comment=comment,
        joins=state.joins,
        dimensions=state.dimensions,
        measures=state.all_measures,
        untranslatable=state.untranslatable,
        base_measure_count=len(state.base_measures),
        dax_measure_count=len(state.translated),
        switch_measure_count=len(state.switch_measures),
        implicit_measure_count=len(state.implicit_measures),
        source_filter=state.source_filter,
        source_sql=state.source_sql,
    )
