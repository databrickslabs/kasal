"""Table processor — extracted from pipeline.py for readability.

Contains the per-table translation pipeline (Pass 1, Pass 2, overrides,
SWITCH decomposition, source SQL enrichment, union/embed injection).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from . import approximations, window_specs
from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .dax_condition_sql import _sql_str_literal
from .dependency_graph import build_dependency_graph
from .filtered_measure_refs import plain_aggregate, resolve_filtered_references
from .implicit_column_builder import build_implicit_measures
from .join_detector import _sanitize_alias
from .llm_answer_checks import column_line, known_names, table_columns
from .m_transform_folder import MTransformFolder
from .measure_arithmetic import resolve_measure_arithmetic
from .pbi_parameter_resolver import PbiParameterResolver
from .slicer_parameter_text import with_parameter_lines
from .sql_division import with_divide_alternate
from .sql_measure_sanitizer import not_emitted_reason, rejection_reason
from .sql_post_processor import SqlPostProcessor
from .table_structure import build_table_structure
from .table_unflatten import UnflattenPolicy
from .utils import (
    col_to_readable,
    free_name,
    run_async,
    spark_sql_compat,
    to_snake_case,
)

logger = logging.getLogger(__name__)


def _detect_common_exclusions(dax_measures: list[dict], source_cols: set) -> list[str]:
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


def _is_real_switch_decomp(entry: Any) -> bool:
    """True when a config switch_decomposition entry carries REAL SQL.

    `derive_switch_decompositions` emits skeleton entries whose ``raw_expr`` is a
    literal ``"TODO: SQL expression for SWITCH measure ..."`` placeholder. Those
    are NOT authoritative and must not suppress the LLM (Step 5d) nor rebuild a
    TODO stub over an LLM-translated measure (Step 6). Only a structured
    ``num``/``den`` decomposition or a non-TODO ``raw_expr`` counts as real.
    """
    if not isinstance(entry, dict):
        return False
    raw = entry.get("raw_expr")
    if raw is not None:
        return not str(raw).lstrip().upper().startswith("TODO")
    return "num" in entry and "den" in entry


# Keywords that classify a measure as a PBI UI artifact (not a real business measure)
_ARTIFACT_SKIP_KEYWORDS = (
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


@dataclass
class TableProcessorContext:
    """Bundles all pipeline instance variables needed by process_table."""

    config: dict
    mquery_tables: dict[str, TableInfo]
    translator: Any  # DaxTranslator
    join_detector: Any  # JoinDetector
    scan_data: dict
    enrichment_joins: dict
    inactive_rels: list[dict]
    unflatten_tables: bool
    llm_config: dict
    calc_groups: list
    inner_dim_joins: bool
    dimension_exclusions: dict
    cross_table_measures: list[TranslationResult]
    filter_warnings: list[str]
    limitations: dict[str, list]
    source_columns: dict[str, list[str]] = field(default_factory=dict)
    # Where a flattened name may be rebuilt (table_unflatten); None: from the flag and config.
    unflatten_policy: UnflattenPolicy | None = None
    # The view's selector parameters the LLM is told about (slicer_parameter_text).
    slicer_parameters: list[dict] = field(default_factory=list)
    # Measures the LLM fallback is not offered (original names, lower case): a what-if
    # parameter's value is decided by its own route (what_if_values.held_from_llm).
    llm_held: frozenset[str] = frozenset()


def _unflatten_policy(ctx: TableProcessorContext) -> UnflattenPolicy:
    """The run's unflatten policy; one from the flag and the config when none was given."""
    if ctx.unflatten_policy is None:
        ctx.unflatten_policy = UnflattenPolicy.from_inputs(
            ctx.unflatten_tables, ctx.config
        )
    return ctx.unflatten_policy


def expand_calculation_groups(
    base_measures: list[TranslationResult],
    calc_groups: list,
    limitations: dict[str, list],
) -> list[TranslationResult]:
    """Expand calculation groups x base measures into explicit UCMV measures."""
    if not calc_groups:
        return []
    expanded: list[TranslationResult] = []
    for cg in calc_groups:
        cg_name = cg.get("name", "unknown")
        for item in cg.get("items", []):
            item_name = item.get("name", "")
            item_expr_template = item.get("expression", "SELECTEDMEASURE()")
            for base in base_measures:
                expanded_name = f"{base.measure_name}_{to_snake_case(item_name)}"
                # Replace SELECTEDMEASURE() with MEASURE(base)
                expanded_expr = item_expr_template.replace(
                    "SELECTEDMEASURE()", f"MEASURE({base.measure_name})"
                )
                expanded.append(
                    TranslationResult(
                        measure_name=expanded_name,
                        original_name=f"{base.original_name} ({item_name})",
                        sql_expr=expanded_expr,
                        is_translatable=True,
                        skip_reason=f"Expanded from calculation group: {cg_name}",
                        dax_expression=f"SELECTEDMEASURE() from {cg_name}/{item_name}",
                        confidence="medium",
                        category="calculation_group",
                    )
                )
    if expanded:
        limitations.setdefault("calculation_groups_expanded", []).append(
            {
                "group_count": len(calc_groups),
                "expanded_count": len(expanded),
            }
        )
    return expanded


def _keep_switch(
    built: TranslationResult,
    switch_measures: list[TranslationResult],
    untranslatable: list[TranslationResult],
) -> bool:
    """File a built SWITCH measure; one the config cannot build (join alias still a
    TODO) becomes a gap instead of aborting the table."""
    if not built.is_translatable:
        untranslatable.append(built)
        return False
    switch_measures.append(built)
    return True


def _route_dax_measures(
    dax_measures: list[dict],
    table_key: str,
    ctx: "TableProcessorContext",
    trivial_only: bool,
    llm_enabled: bool,
    clean_unresolved_vars_fn: Callable[[str], str],
    base_names: set,
    translated: list,
    untranslatable: list,
    group_by_columns: Sequence[str] = (),
) -> int:
    """Rule-translate each measure (only trivial ones in llm_first mode); the rest goes to
    ``untranslatable`` for the LLM. A measure the previous verify-numbers cycle flagged
    (``refinement_feedback_by_measure``) always goes to the LLM with its hint: on the rule
    path it would get the same SQL again, and the cycle could not improve it.

    A rule's SQL the guards reject (``rejection_reason``) is not a translation: the measure
    goes to ``untranslatable`` with the finding, here and not only when the view is finished,
    so that the LLM step is offered it and nothing is resolved against it. Last, the measures
    that are a plain aggregate of this view under a filter on the fact's own columns are
    translated (``filtered_measure_refs``). Returns the number of cross-table measures
    translated."""
    feedback = (ctx.llm_config or {}).get("refinement_feedback_by_measure") or {}
    cross_table_translated = 0
    aggregates: dict[str, str] = {}
    for dm in dax_measures:
        result = ctx.translator.translate(dm, table_key, trivial_only=trivial_only)
        flagged = llm_enabled and (
            result.original_name in feedback or result.measure_name in feedback
        )
        if result.is_translatable and flagged and result.dax_expression:
            result.is_translatable = False
            result.skip_reason = (
                "did not match Power BI: re-translate with the deviation"
            )
        if result.is_translatable:
            result.sql_expr = clean_unresolved_vars_fn(result.sql_expr)
            # Another Power BI measure has this view name ("OT BP" and "OT_BP"): a name of
            # its own, so that neither is lost (a column sum of the name is still merged).
            if any(
                t.measure_name == result.measure_name
                and t.original_name != result.original_name
                for t in translated
            ):
                result.measure_name = free_name(result.measure_name, base_names)
            # A rule that dropped DIVIDE's alternate result gets it back where that is safe.
            if result.sql_expr:
                result.sql_expr = with_divide_alternate(
                    result.dax_expression, result.sql_expr
                )[0]
            if result.measure_name in base_names:
                if not result.window_spec and plain_aggregate(result.sql_expr):
                    aggregates[result.original_name] = result.sql_expr
                continue
            # A rule's window measure is judged on the finished view, as before: steps
            # 5a-fix and 5a-fix2 below still change or drop its window.
            # A removed-context measure is judged once its windows are placed (context_removal).
            bad = (
                None
                if result.window_spec or result.removed_context
                else rejection_reason(result.dax_expression, result.sql_expr)
            )
            if bad:
                result.is_translatable = False
                result.sql_expr = None
                result.window_spec = None
                result.skip_reason = not_emitted_reason(bad)
                untranslatable.append(result)
                continue
            translated.append(result)
            base_names.add(result.measure_name)
            if (
                not result.window_spec
                and not result.removed_context
                and plain_aggregate(result.sql_expr)
            ):
                aggregates[result.original_name] = result.sql_expr
            if result.category == "cross_table_translated":
                cross_table_translated += 1
        else:
            untranslatable.append(result)
            if result.category == "cross_table":
                ctx.cross_table_measures.append(result)
    for found in resolve_filtered_references(
        untranslatable,
        table_key,
        aggregates,
        group_by_columns,
        lambda condition, key: ctx.translator._dax_condition_to_sql(condition, key),
    ):
        untranslatable.remove(found)
        if found.measure_name not in base_names:
            translated.append(found)
            base_names.add(found.measure_name)
    return cross_table_translated


def _source_column_names(table_info: TableInfo) -> list[str]:
    """The fact's source column names (its aggregate columns), empty names dropped."""
    names = (
        c.get("source_col") or c.get("name")
        for c in (table_info.aggregate_columns or [])
    )
    return [n for n in names if n]


def _fact_table_context(
    table_info: TableInfo,
    source_table: str | None,
    joins: list[dict],
    view_columns: list[str] | None = None,
    known_columns: list[str] | None = None,
) -> str:
    """The fact-table block the LLM reads for a table's measures: its source columns,
    group-by columns, joined aliases and static filters. Built once per table.
    ``view_columns``: the deployed source view's real columns, when they are known."""
    _ctx_lines = [f"- source table: {source_table or '(unknown)'}"]
    _agg_cols: list[str] = _source_column_names(table_info)
    if view_columns:  # the Power Query's inner names are not columns of the view
        _ctx_lines.append(
            "- columns of the source view (the ONLY names valid as source.<col>): "
            + ", ".join(sorted(set(view_columns))[:200])
        )
    elif _agg_cols:
        _ctx_lines.append(
            f"- fact source columns (use as source.<col>): {', '.join(sorted(set(_agg_cols))[:60])}"
        )
    if (
        not view_columns and known_columns
    ):  # the query's select list (llm_answer_checks)
        _ctx_lines.append(column_line(known_columns))
    if table_info.group_by_columns:
        _ctx_lines.append(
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
    _join_aliases: list[str] = []
    _seen_alias: set[str] = set()
    for _j in joins:
        _nm = _j.get("name")
        if _nm and _nm not in _seen_alias:
            _seen_alias.add(_nm)
            _join_aliases.append(_nm)
    for alias in getattr(table_info, "dim_source_tables", None) or {}:
        if alias not in _seen_alias:
            _seen_alias.add(alias)
            _join_aliases.append(alias)
    if _join_aliases:
        _ctx_lines.append(
            "- joined dimensions (reference columns as ALIAS.<col> using EXACTLY "
            "these aliases; a DAX filter on a dim table maps to its alias, "
            "e.g. Dim_Wkctr[x] → dim_wkctr.x): "
            f"{', '.join(_join_aliases[:30])}"
        )
    if getattr(table_info, "static_filters", None):
        _ctx_lines.append(
            f"- table-level filters already applied: {'; '.join(table_info.static_filters[:10])}"
        )
    return "\n".join(_ctx_lines)


def _llm_context(
    ctx: TableProcessorContext,
    table_key: str,
    table_info: TableInfo,
    source_table: str | None,
    joins: list[dict],
) -> str:
    """``_fact_table_context`` with the fact's real view columns, when the run knows them,
    and the view's selector parameters."""
    return with_parameter_lines(
        _fact_table_context(
            table_info,
            source_table,
            joins,
            ctx.source_columns.get(table_key),
            table_columns(table_info),
        ),
        ctx.slicer_parameters,
    )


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

    # Precedence: if config-gen supplied an AUTHORITATIVE SWITCH decomposition
    # for a measure (Step 6, real SQL from the $SYSTEM.MDSCHEMA_MEASURES API),
    # that customer-validated SQL wins over a best-effort LLM attempt: exclude it.
    #
    # BUT `derive_switch_decompositions` also emits SKELETON entries whose
    # `raw_expr` is a literal "TODO: SQL expression for SWITCH measure ..."
    # placeholder (no real SQL). Those are NOT authoritative — they're exactly
    # the measures we want the skill-corpus LLM to translate. So only a
    # decomposition carrying real SQL (structured num/den, or a raw_expr that
    # isn't a TODO stub) suppresses the LLM. TODO skeletons fall through.
    _decomp_entries = ctx.config.get("switch_decompositions", {}).get(table_key, {})
    _authoritative_names: set[str] = set()
    if isinstance(_decomp_entries, list):
        _authoritative_names = {
            d.get("name", "") for d in _decomp_entries if _is_real_switch_decomp(d)
        }
    elif isinstance(_decomp_entries, dict):
        # dict form: values are per-branch sql_expr maps — treat any present
        # branch SQL as authoritative (Step 6 emits it directly).
        _authoritative_names = {
            k for k, v in _decomp_entries.items() if isinstance(v, dict) and v
        }
    _llm_batch = [
        m
        for m in untranslatable
        if m.category != "external_measure"  # EXTERNALMEASURE: never translated in part
        and m.original_name not in _authoritative_names
        and to_snake_case(m.original_name) not in _authoritative_names
        and m.original_name.strip().lower() not in ctx.llm_held
    ]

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
        llm_translated = []
        for m in llm_results:
            if m.is_translatable:
                llm_translated.append(m)
                base_names.add(m.measure_name)
                original_to_snake[m.original_name] = m.measure_name
        if llm_translated:
            translated.extend(llm_translated)
            untranslatable = [
                m
                for m in untranslatable
                if m.measure_name not in {t.measure_name for t in llm_translated}
            ]
            logger.info(
                f"[DAX_LLM] {len(llm_translated)} measures translated via LLM fallback for {table_key}"
            )
    except Exception as e:
        logger.warning(f"[DAX_LLM] LLM fallback failed for {table_key}: {e}")
        # Fail-open: LLM errors never block measures
    return translated, untranslatable


_IDENTITY_RATIO = re.compile(r"^\(?(.*?)\)?\s*/\s*NULLIF\(\(?(\1)\)?,\s*0\)$")


def _drop_switch_stubs(
    translated: list[TranslationResult],
    untranslatable: list[TranslationResult],
    replaced: set[str],
) -> list[TranslationResult]:
    """``translated`` without the DAX stubs a SWITCH decomposition stands in for: a measure
    the decomposition built under the same name (``replaced``), and an identity ratio (the
    same expression over itself, always 1), which goes to ``untranslatable`` with the reason
    (the decomposition's name, when it has one, says it is covered)."""
    kept = []
    for m in translated:
        if _IDENTITY_RATIO.match(m.sql_expr or ""):
            m.sql_expr, m.is_translatable = None, False
            m.skip_reason = "the translation is a ratio of one expression to itself"
            untranslatable.append(m)
        elif m.measure_name not in replaced:
            kept.append(m)
    return kept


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
    source_table = table_info.source_table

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
    base_measures = structure.base_measures
    base_names = structure.base_names
    dimensions = structure.dimensions
    joins = structure.joins
    fact_joins = structure.fact_joins

    # ── Step 5: Translate DAX measures (pass fact_joins for cross-table resolution)
    translated: list[TranslationResult] = []
    untranslatable: list[TranslationResult] = []
    cross_table_translated_count = 0

    # Set fact joins on translator for cross-table resolution
    ctx.translator.set_fact_joins(fact_joins)

    # llm_first (default when LLM enabled): regex runs only as a trivial fast-path;
    # everything non-trivial routes to the skill-corpus LLM translator. Falls back
    # to full regex-primary when the mode is 'regex_first' or the LLM is disabled.
    _mode = (ctx.llm_config or {}).get("translation_mode", "llm_first")
    _llm_enabled = bool(ctx.llm_config and ctx.llm_config.get("use_llm_fallback"))
    _trivial_only = _llm_enabled and _mode == "llm_first"

    cross_table_translated_count += _route_dax_measures(
        dax_measures,
        table_key,
        ctx,
        _trivial_only,
        _llm_enabled,
        clean_unresolved_vars_fn,
        base_names,
        translated,
        untranslatable,
        table_info.group_by_columns,
    )

    # 5a-fix. window.order: hardcoded 'date_key' -> the table's GROUP BY period dim.
    _PERIOD_DIM_PRIORITY = ctx.config.get(
        "period_dim_priority", ["fiscper", "fiscal_year_period", "date_key"]
    )
    period_dim = next(
        (d for d in _PERIOD_DIM_PRIORITY if d in table_info.group_by_columns),
        "date_key",
    )
    for m in translated:
        if period_dim == "date_key":
            continue
        for spec in window_specs.specs(m.window_spec):
            if spec.get("order") == "date_key":
                spec["order"] = period_dim

    # 5a-fix2. Drop window measures on INT period columns (configurable).
    _INT_PERIOD_DIMS = set(
        ctx.config.get("int_period_dims", ["fiscper", "fiscal_year_period"])
    )
    if period_dim in _INT_PERIOD_DIMS:
        win_translated = []
        for m in translated:
            if m.window_spec:
                m.window_spec = None
                m.sql_expr = None
                m.is_translatable = False
                m.skip_reason = f"SAMEPERIODLASTYEAR on INT period column ({period_dim}) — needs DATE type"
                untranslatable.append(m)
            else:
                win_translated.append(m)
        translated = win_translated

    # ── Step 5a-override: inject manual overrides ──
    manual_overrides = ctx.config.get("manual_overrides", {}).get(table_key, [])
    _untranslatable_names = {m.measure_name for m in untranslatable}
    for override in manual_overrides:
        override_name = override["name"]
        # Skip if already translated AND not still untranslatable
        # (duplicate measure entries can appear in both lists)
        if override_name in base_names and override_name not in _untranslatable_names:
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
        translated.append(result)
        base_names.add(override_name)
        # Remove from untranslatable if it was there
        untranslatable = [m for m in untranslatable if m.measure_name != override_name]

    # ── Step 5b: Pass 2 — measure arithmetic: [A]-[B] -> MEASURE() refs
    original_to_snake: dict[str, str] = {}
    for m in base_measures + translated:
        original_to_snake[m.original_name] = m.measure_name

    # Build dependency graph for topological ordering of untranslatable measures
    dep_graph = build_dependency_graph(
        [
            {"measure_name": m.original_name, "dax_expression": m.dax_expression}
            for m in untranslatable
        ]
    )
    # Mark cyclic measures as untranslatable with specific reason
    for cycle_group in dep_graph.get("cycles", []):
        cycle_names = set(cycle_group)
        for m in untranslatable:
            if m.original_name in cycle_names:
                m.skip_reason = (
                    f"Circular dependency: {' ↔ '.join(sorted(cycle_group)[:3])}"
                )
    # Build topo order lookup for processing priority
    _topo_priority = {name: i for i, name in enumerate(dep_graph.get("topo_order", []))}

    translated, untranslatable = resolve_measure_arithmetic(
        translated,
        untranslatable,
        base_names,
        original_to_snake,
        _topo_priority,
        resolve_var_chain_fn=resolve_var_chain_fn,
        extract_divide_args_fn=extract_divide_args_fn,
    )

    # ── Step 5d: LLM fallback for remaining untranslatable measures (opt-in) ──
    translated, untranslatable = _llm_fallback_step(
        ctx,
        table_key,
        table_info,
        joins,
        translated,
        untranslatable,
        base_names,
        original_to_snake,
        _topo_priority,
    )

    # ── Step 5c: Multi-pass cascade — reclassify DIVIDE/SAMEPERIODLASTYEAR/No-match
    for _cascade_pass in range(5):
        artifact_names = {
            m.original_name
            for m in untranslatable
            if any(kw in m.skip_reason for kw in _ARTIFACT_SKIP_KEYWORDS)
        }
        changed = 0
        for m in untranslatable:
            cascade_skip = (
                "DIVIDE sub-expression" in m.skip_reason
                or "No pattern match" in m.skip_reason
                or "SAMEPERIODLASTYEAR" in m.skip_reason
            )
            if cascade_skip:
                refs: set[str] = set()
                for ref_match in re.finditer(r"\[([^\]]+)\]", m.dax_expression):
                    ref_name = ref_match.group(1)
                    before = m.dax_expression[: ref_match.start()].rstrip()
                    if before and re.search(r"[\w']$", before):
                        continue  # Table[col] or 'Table'[col]
                    refs.add(ref_name)
                if (
                    refs
                    and all(r in artifact_names or r in base_names for r in refs)
                    and any(r in artifact_names for r in refs)
                ):
                    m.skip_reason = "PY/DIVIDE over PBI artifacts (display-only)"
                    changed += 1
        if changed == 0:
            break

    # ── Step 6: SWITCH decomposition ──────────────────────────────────
    switch_decomps = ctx.config.get("switch_decompositions", {})
    switch_measures: list[TranslationResult] = []
    if table_key in switch_decomps:
        dax_translated_names = {m.measure_name for m in translated}
        entries = switch_decomps[table_key]
        # Support both list (original monolith) and dict (Kasal structured) formats
        if isinstance(entries, list):
            # Names already translated (regex or LLM) as real SQL this run.
            _real_translated = {m.measure_name for m in translated if m.sql_expr}
            for defn in entries:
                # A TODO-skeleton decomposition must NOT overwrite a measure the
                # LLM already translated to real SQL at Step 5d. Only rebuild the
                # skeleton when the measure isn't already a real translation.
                if (
                    not _is_real_switch_decomp(defn)
                    and defn["name"] in _real_translated
                ):
                    continue
                if (
                    defn["name"] not in base_names
                    or defn["name"] in dax_translated_names
                ):
                    built = build_switch_measure_fn(
                        defn, filter_sets=ctx.translator.filter_sets
                    )
                    if _keep_switch(built, switch_measures, untranslatable):
                        base_names.add(defn["name"])
        elif isinstance(entries, dict):
            for parent_name, branches in entries.items():
                if not isinstance(branches, dict):
                    continue
                for branch_name, branch_config in branches.items():
                    snake = to_snake_case(branch_name)
                    sql_expr = branch_config.get("sql_expr", "")
                    if sql_expr:
                        switch_measures.append(
                            TranslationResult(
                                measure_name=snake,
                                original_name=branch_name,
                                sql_expr=sql_expr,
                                is_translatable=True,
                                skip_reason="",
                                dax_expression=f"SWITCH branch of [{parent_name}]",
                                confidence="high",
                                category="switch_decomposition",
                            )
                        )
                        base_names.add(snake)

        if isinstance(entries, list):
            # When SWITCH decompositions exist, remove DAX stubs that are:
            # a) identity ratios (num == den -> always 1.0) -- replaced by decomposed measures
            # b) duplicated by a SWITCH measure with same name
            switch_names = {d["name"] for d in entries}
            added = switch_names & {sm.measure_name for sm in switch_measures}
            translated = _drop_switch_stubs(translated, untranslatable, added)

            # 6b. Reclassify untranslatable DAX measures covered by SWITCH decompositions
            reclassified_untranslatable = []
            for m in untranslatable:
                m_snake = (
                    to_snake_case(m.original_name)
                    if hasattr(m, "original_name")
                    else m.measure_name
                )
                if m_snake in switch_names:
                    m.skip_reason = "Covered by SWITCH decomposition (not a gap)"
                reclassified_untranslatable.append(m)
            untranslatable = reclassified_untranslatable

    # ── Step 6b-late: arithmetic over measures the LLM, SWITCH or prior-year pass
    # translated after Step 5b (a measure the LLM declined only because its base was not
    # in the list yet).
    translated, untranslatable = resolve_measure_arithmetic(
        translated,
        untranslatable,
        base_names,
        original_to_snake,
        _topo_priority,
        resolve_var_chain_fn=resolve_var_chain_fn,
        extract_divide_args_fn=extract_divide_args_fn,
    )

    # ── Step 6c: Auto-add joins referenced by SWITCH/DAX measures ──────
    _all_translated_measures = translated + switch_measures
    if _all_translated_measures:
        existing_aliases = {j["name"] for j in joins}
        join_key_map = ctx.config.get("join_key_map", {})
        for sm in _all_translated_measures:
            if not sm.sql_expr:
                continue
            for alias_match in re.finditer(r"\b(\w+)\.(\w+)", sm.sql_expr):
                alias = alias_match.group(1)
                if alias == "source" or alias in existing_aliases:
                    continue
                # Find this alias in join_key_map
                for dim_name, jk in join_key_map.items():
                    if jk.get("alias") == alias:
                        # Try mquery_tables first, then fact table's dim_source_tables
                        dim_info = ctx.mquery_tables.get(dim_name)
                        source_table = ""
                        if dim_info and dim_info.source_table:
                            source_table = dim_info.source_table
                        else:
                            # Fallback: check fact table's dim_source_tables (from MQuery JOINs)
                            fact_dims = table_info.dim_source_tables
                            for fact_alias, fact_src in fact_dims.items():
                                if (
                                    fact_alias.lower() == alias
                                    or dim_name.lower() in fact_alias.lower()
                                ):
                                    source_table = fact_src
                                    break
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
                        if not source_table:
                            logger.warning(
                                f"[{table_key}] Cannot auto-add join '{alias}' — "
                                f"no source table found for {dim_name}. "
                                f"Add 'source_table' to join_key_map['{dim_name}'] in config."
                            )
                            break
                        join_key = jk.get("join_key", "")
                        alt_on = jk.get("alt_join_on", "")
                        join_on = (
                            alt_on
                            if alt_on
                            else f'source.{join_key} = {alias}.{jk.get("dim_key", join_key)}'
                        )
                        joins.append(
                            {
                                "name": alias,
                                "source": source_table,
                                "join_on": join_on,
                            }
                        )
                        existing_aliases.add(alias)
                        logger.info(
                            f"[{table_key}] Auto-added join '{alias}' → {source_table}"
                        )
                        # Add curated dim columns as dimensions
                        for dc in jk.get("dim_columns", []):
                            if isinstance(dc, dict):
                                d_name = dc["name"]
                                d_expr = f"{alias}.{dc['expr']}"
                            else:
                                d_name = dc
                                d_expr = f"{alias}.{dc}"
                            if d_name not in {d["name"] for d in dimensions}:
                                dimensions.append(
                                    {
                                        "name": d_name,
                                        "expr": d_expr,
                                        "comment": f'{d_name.replace("_", " ").capitalize()} from {alias}',
                                    }
                                )
                        break

    # Step 6d: implicit visual-column measures (see implicit_column_builder.py).
    implicit_measures = build_implicit_measures(
        ctx.config.get("implicit_column_measures", {}).get(table_key, []), base_names
    )

    # ── Step 7: Merge: base + DAX translated + SWITCH decomposed + implicit ──
    all_measures = base_measures + translated + switch_measures + implicit_measures

    # Expand calculation groups if configured (Agent 8)
    calc_expanded = expand_calculation_groups(
        base_measures, ctx.calc_groups, ctx.limitations
    )
    if calc_expanded:
        all_measures.extend(calc_expanded)

    # ── Step 7a: Rewrite cross-fact FILTER expressions for pivoted joins.
    for fj in fact_joins:
        pivot_kbi_map = fj.get("_pivot_kbi_map")
        if not pivot_kbi_map:
            continue
        alias = fj["name"]
        fj_cfg = fj.get("_fact_join_config", {})
        val_col = fj_cfg.get("value_col", "val")
        _cm = fj_cfg.get("column_map", {})
        val_col = _cm.get(val_col, val_col)
        kbi_col = fj_cfg.get("pivot_col", "kbi_col")

        _filter_start = re.compile(
            rf"SUM\({re.escape(alias)}\.{re.escape(val_col)}\)\s*FILTER\s*\(WHERE\s+"  # a regex over generated SQL, every part re.escape'd — nosemgrep: tmp.databricks.sql-injection.fstring-where
            rf"{re.escape(alias)}\.{re.escape(kbi_col)}\s*"
            rf"(?:=\s*\'(\w+)\'|IN\s*\(([^)]+)\))",
            re.IGNORECASE,
        )

        def _rewrite(
            expr: str | None,
            _fs: re.Pattern[str] = _filter_start,
            _alias: str = alias,
            _pkm: Any = pivot_kbi_map,
        ) -> str | None:
            if not expr:
                return expr
            result_parts: list[str] = []
            pos = 0
            for hit in _fs.finditer(expr):
                result_parts.append(expr[pos : hit.start()])
                if hit.group(1):  # = 'CODE'
                    code = hit.group(1)
                    replacement = (
                        f'SUM({_alias}.{_pkm.get(code, f"sc_{code.lower()}")})'
                    )
                else:  # IN ('X','Y')
                    codes = re.findall(r"'([A-Z0-9]+)'", hit.group(2))
                    parts = [
                        f'SUM({_alias}.{_pkm.get(c, f"sc_{c.lower()}")})' for c in codes
                    ]
                    inner = " + ".join(parts) if parts else hit.group(0)
                    replacement = f"({inner})" if len(parts) > 1 else inner
                result_parts.append(replacement)
                filter_paren = expr.index(
                    "(", hit.start() + expr[hit.start() :].upper().find("FILTER") + 6
                )
                depth, j = 1, filter_paren + 1
                while j < len(expr) and depth > 0:
                    if expr[j] == "(":
                        depth += 1
                    elif expr[j] == ")":
                        depth -= 1
                    j += 1
                pos = j
            result_parts.append(expr[pos:])
            return "".join(result_parts)

        for m in all_measures:
            m.sql_expr = _rewrite(m.sql_expr)

    # ── Step 7b: Validate filter consistency ──────────────────────────
    fc_warnings = validate_filter_consistency_fn(all_measures)
    if fc_warnings:
        ctx.filter_warnings.extend([f"{table_key}: {w}" for w in fc_warnings])

    # ── Source filter validation ──────────────────────────────────────
    source_filter = ""
    if table_info.static_filters:
        known_cols = set(table_info.group_by_columns)
        known_cols.update(c["name"] for c in table_info.aggregate_columns)
        known_cols.update(c.get("source_col", "") for c in table_info.aggregate_columns)
        known_cols.update(c["name"] for c in table_info.calculated_columns)
        for col_m in re.finditer(
            r"\b(\w+)\s+AS\s+`?(\w+)`?", table_info.full_sql, re.IGNORECASE
        ):
            known_cols.add(col_m.group(2))
        _CTE_ARTIFACT_COLS = {"row_num", "rn", "row_number"}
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
            ref_cols = set(re.findall(r"\bsource\.(\w+)", filt))
            bare_cols = set(re.findall(r"\b(\w+)\s*(?:=|<>|!=|IN\b|<|>|<=|>=)", filt))
            all_ref_cols = ref_cols | bare_cols
            if all_ref_cols & _CTE_ARTIFACT_COLS:
                ctx.filter_warnings.append(
                    f'{table_key}: dropped filter "{filt}" — CTE artifact column: {all_ref_cols & _CTE_ARTIFACT_COLS}'
                )
                continue
            if known_cols and ref_cols and not ref_cols.issubset(known_cols):
                unknown = ref_cols - known_cols
                ctx.filter_warnings.append(
                    f'{table_key}: dropped filter "{filt}" — unknown columns: {unknown}'
                )
                continue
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
            real_bare = {
                c
                for c in bare_cols
                if c.upper() not in _SQL_KEYWORDS and not c.isdigit()
            }
            unknown_bare = real_bare - known_cols - _CTE_ARTIFACT_COLS
            if unknown_bare:
                ctx.filter_warnings.append(
                    f'{table_key}: dropped filter "{filt}" — unknown bare columns: {unknown_bare}'
                )
                continue
            valid_filters.append(filt)
        source_filter = " AND ".join(valid_filters)

    # ── PROP-5: lift recurring DAX exclusion predicates to the view filter ──
    # The GT applies exclusions like comp_code NOT IN ('0403','0550','0307') at the
    # view level; in the DAX these appear per-measure as FILTER(dim, col<>'0307').
    # Detect exclusion predicates on a SOURCE column shared across most measures and
    # add them once to source_filter (default on; disable via lift_common_exclusions).
    if ctx.config.get("lift_common_exclusions", True) and dax_measures:
        known_source_cols = set(table_info.group_by_columns)
        known_source_cols.update(c["name"] for c in table_info.aggregate_columns)
        known_source_cols.update(
            c.get("source_col", "") for c in table_info.aggregate_columns
        )
        lifted = _detect_common_exclusions(dax_measures, known_source_cols)
        if lifted:
            existing = [source_filter] if source_filter else []
            source_filter = " AND ".join(existing + lifted)
            ctx.filter_warnings.append(
                f"{table_key}: lifted {len(lifted)} common exclusion filter(s) "
                f"to view level: {lifted}"
            )

    # ── Source SQL enrichment: inline SQL from PBI native queries ─────
    source_sql = ""

    # Fallback: use raw_transpiled_sql directly when scan data is absent
    if (
        not source_sql
        and table_info.raw_transpiled_sql
        and table_key not in (ctx.scan_data or {})
    ):
        raw = table_info.raw_transpiled_sql
        as_match = re.search(r"\bAS\s*\n", raw, re.IGNORECASE)
        if not as_match:
            as_match = re.search(r"\bAS\s+(?=SELECT|WITH)", raw, re.IGNORECASE)
        if as_match:
            candidate = raw[as_match.end() :].strip()
            first_kw = (
                candidate.lstrip().split()[0].upper() if candidate.strip() else ""
            )
            if first_kw in ("SELECT", "WITH"):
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
                source_sql = candidate
                source_filter = ""

    if ctx.scan_data and table_key in ctx.scan_data:
        scan_info = ctx.scan_data[table_key]

        base_sql = ""
        if table_info.raw_transpiled_sql:
            raw = table_info.raw_transpiled_sql
            as_match = re.search(r"\bAS\s*\n", raw, re.IGNORECASE)
            if as_match:
                base_sql = raw[as_match.end() :].strip()
            else:
                as_match2 = re.search(r"\bAS\s+(?=SELECT|WITH)", raw, re.IGNORECASE)
                if as_match2:
                    base_sql = raw[as_match2.end() :].strip()
        if not base_sql:
            base_sql = scan_info.native_sql

        resolver = PbiParameterResolver(
            parameter_defaults=ctx.config.get("parameter_defaults"),
        )
        folder = MTransformFolder()
        post_processor = SqlPostProcessor(
            unflatten_tables=ctx.unflatten_tables,
            unflatten_policy=_unflatten_policy(ctx),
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
        _post_fold_arms = len(
            re.split(
                r"\bUNION\s+ALL\b|\bUNION\b",
                final_sql,
                flags=re.IGNORECASE,
            )
        )
        if _pre_fold_arms > 1 and _post_fold_arms < _pre_fold_arms:
            logger.warning(
                f"[{table_key}] UNION arm loss during fold: {_pre_fold_arms} → {_post_fold_arms}. "
                f"Falling back to unfolded SQL."
            )
            final_sql = resolved_sql

        final_sql = post_processor.process(final_sql)

        # Normalize mixed-case column aliases to lowercase
        def _lc_alias(m_alias: re.Match[str]) -> str:
            a = m_alias.group(1)
            return (
                f"AS {a.lower()}"
                if a != a.upper() and a != a.lower()
                else m_alias.group(0)
            )

        final_sql = re.sub(r"\bAS\s+(\w+)", _lc_alias, final_sql)
        source_sql = final_sql
        source_filter = ""  # folded into the inline SQL

        # Flag aggregation tables (Import mode alongside DirectQuery tables)
        if scan_info.storage_mode == "Import":
            ctx.limitations.setdefault("aggregation_warnings", []).append(
                {
                    "table": table_key,
                    "storage_mode": scan_info.storage_mode,
                    "warning": "Import-mode table may be an aggregation table. Verify source grain.",
                }
            )

        # Add dimensions for columns created by M transforms (not in native SQL)
        existing_dim_names = {d["name"] for d in dimensions}
        first_arm = re.split(r"\bUNION\b", final_sql, maxsplit=1, flags=re.IGNORECASE)[
            0
        ]
        sel_m = re.match(
            r"\s*SELECT\s+(.*?)\s+FROM\s+", first_arm, re.IGNORECASE | re.DOTALL
        )
        if sel_m:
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
                _excl = ctx.dimension_exclusions.get(table_key, set())
                if (
                    col_name.lower() not in existing_dim_names
                    and col_name not in existing_dim_names
                    and col_name.lower() not in _excl
                ):
                    dimensions.append(
                        {
                            "name": col_name.lower(),
                            "expr": f"source.{col_name.lower()}",
                            "comment": col_to_readable(col_name),
                        }
                    )
                    existing_dim_names.add(col_name.lower())

    # ── Step 7c-union: UNION ALL injection ────────────────────────────
    last_union_arms = [j for j in fact_joins if j.get("_union_mode")]
    union_arms = last_union_arms
    if union_arms and source_sql:
        for ua in union_arms:
            arm_sql = ua["_union_arm_sql"]
            null_cols = ua["_null_pivot_cols"]
            excl_filter = ua.get("_primary_exclude_filter", "")
            pivot_map = ua.get("_pivot_kbi_map", {})

            wrapped = f"SELECT *, {null_cols}\nFROM (\n{source_sql}\n) _primary_source"  # pivot aliases from validated KBI codes — nosemgrep: tmp.databricks.sql-injection.fstring-select
            if excl_filter:
                wrapped += f"\nWHERE {excl_filter}"

            agg_nulls = ", ".join(
                f"CAST(NULL AS DOUBLE) AS {_sanitize_alias(c['name'])}"
                for c in table_info.aggregate_columns
            )
            union_arm = f"SELECT *, {agg_nulls}\nFROM (\n{arm_sql}\n) _union_arm"  # aggregate names validated above — nosemgrep: tmp.databricks.sql-injection.fstring-select
            source_sql = f"{wrapped}\nUNION ALL\n{union_arm}"

            existing_dim_names = {d["name"] for d in dimensions}
            for col_name in pivot_map.values():
                if col_name not in existing_dim_names:
                    dimensions.append(
                        {
                            "name": col_name,
                            "expr": f"source.{col_name}",
                            "comment": f"Pivot column from union arm ({col_name})",
                        }
                    )
                    existing_dim_names.add(col_name)

        joins = [j for j in joins if not j.get("_union_mode")]

    # ── Step 7c-embed: source-embed injection ─────────────────────────
    embed_joins = [j for j in fact_joins if j.get("_source_embed")]
    last_embed_joins = embed_joins
    if embed_joins and source_sql:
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
            source_sql = (
                f"SELECT _inner.*, {max_selects}\n"  # embed columns and join keys validated above — nosemgrep: tmp.databricks.sql-injection.fstring-select
                f"FROM (\n{source_sql}\n) _inner\n"
                f"LEFT JOIN (\n{inline_sql}\n) {co012_alias}\n"
                f"  ON {on_clause}\n"
                f"GROUP BY ALL"
            )
            existing_dim_names = {d["name"] for d in dimensions}
            for tgt_col in embed_cols.values():
                if tgt_col not in existing_dim_names:
                    dimensions.append(
                        {
                            "name": tgt_col,
                            "expr": f"source.{tgt_col}",
                            "comment": f'Embedded from {ej_embed["_pbi_name"]} (grain-safe)',
                        }
                    )
                    existing_dim_names.add(tgt_col)

        fact_joins = [j for j in fact_joins if not j.get("_source_embed")]
        joins = [j for j in joins if not j.get("_source_embed")]

    # ── Step 7d-embed: rewrite measure expressions for embedded joins ─
    for ej_emb in last_embed_joins:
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
            for m in all_measures:
                if m.sql_expr:
                    for agg in ("SUM", "MAX", "MIN", "AVG"):
                        m.sql_expr = m.sql_expr.replace(
                            f"{agg}({alias_e}.{phys_col})",
                            f"SUM(source.{tgt_col})",
                        )
        for m in all_measures:
            if m.sql_expr and alias_e in m.sql_expr:
                m.sql_expr = _embed_filter_pat.sub("", m.sql_expr)

    # ── Step 7b-union: COALESCE rewrite for union-mode joins ──────────
    for fj_u in last_union_arms:
        alias_u = fj_u["name"]
        pmap_u = fj_u.get("_pivot_kbi_map", {})
        _src_filter_u = re.compile(
            r"SUM\(source\.(\w+)\)\s*FILTER\s*\(WHERE\s+[^)]+\)",
            re.IGNORECASE,
        )
        for m in all_measures:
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

    # ── Step 7e: Unflatten join source table names ────────────────────
    # Only where the rebuilt table is known to exist (table_unflatten).
    if ctx.unflatten_tables and joins:
        policy = _unflatten_policy(ctx)
        for j in joins:
            j["source"] = policy.rebuild(str(j.get("source", "")))

    # ── Build comment block ───────────────────────────────────────────
    t_count = len(translated)
    sw_count = len(switch_measures)
    ic_count = len(implicit_measures)
    u_count = len(untranslatable)
    table_short = table_key.replace("fact_", "").replace("FT_", "").replace("Fact_", "")
    comment_lines = [
        f"{table_short.upper()} — UC Metric View ({table_key})",
        "Auto-generated from MQuery Conversion Report + DAX translation.",
        "",
        f'Source: {source_table.split(".")[-1]}',
        f'Target catalog/schema: {".".join(source_table.split(".")[:2])}',
        "",
        f"{len(base_measures)} base measures (from MQuery SUM columns)",
        f"{t_count} DAX-translated measures"
        + (
            f" ({cross_table_translated_count} cross-table)"
            if cross_table_translated_count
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

    if untranslatable:
        comment_lines.append("")
        comment_lines.append(
            "Untranslatable (sorted by usage — fix high-impact gaps first):"
        )
        for r in sorted(untranslatable, key=lambda m: m.referenced_by, reverse=True):
            _usage = (
                f" [referenced by {r.referenced_by}"
                f' {"measure" if r.referenced_by == 1 else "measures"}]'
                if r.referenced_by
                else ""
            )
            comment_lines.append(f"  {r.original_name} — {r.skip_reason}{_usage}")

    view_name = f'mv_{table_key.lower().replace("ft_", "").replace("fact_", "")}'

    # ── Populate referenced_by (measure→measure in-degree) on every measure ──
    # Prefer the GLOBAL count from config['measure_usage'] (computed by config-gen
    # over the full cross-table measure set). Fall back to a LOCAL graph over this
    # table's measures only when the config key is absent (older config) — note
    # the local fallback is table-scoped and can undercount cross-table refs.
    _measure_usage = (ctx.config or {}).get("measure_usage") or {}
    if not _measure_usage:
        _local_graph = build_dependency_graph(
            [
                {"measure_name": m.original_name, "dax_expression": m.dax_expression}
                for m in (all_measures + untranslatable)
            ]
        )
        _rev = _local_graph.get("reverse_adjacency", {})
        _measure_usage = {name: len(deps) for name, deps in _rev.items()}
    for m in all_measures + untranslatable:
        m.referenced_by = _measure_usage.get(m.original_name, 0)

    return MetricViewSpec(
        fact_table_key=table_key,
        source_table=source_table,
        view_name=view_name,
        comment="\n".join(comment_lines),
        joins=joins,
        dimensions=dimensions,
        measures=all_measures,
        untranslatable=untranslatable,
        base_measure_count=len(base_measures),
        dax_measure_count=len(translated),
        switch_measure_count=len(switch_measures),
        implicit_measure_count=len(implicit_measures),
        source_filter=source_filter,
        source_sql=source_sql,
    )
