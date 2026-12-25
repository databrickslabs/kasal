"""Step 5 of the per-table pipeline: rule translation of each DAX measure, the routing of
what the rules leave to the LLM, and the calculation-group expansion."""

from __future__ import annotations

from collections.abc import Callable, Sequence

from ..data_classes import TranslationResult
from ..filtered_measure_refs import plain_aggregate, resolve_filtered_references
from ..sql_division import with_divide_alternate
from ..sql_measure_sanitizer import not_emitted_reason, rejection_reason
from ..utils import free_name, to_snake_case
from .context import TableBuildState, TableProcessorContext

_DID_NOT_MATCH_REASON = "did not match Power BI: re-translate with the deviation"


def route_step(
    state: TableBuildState,
    ctx: TableProcessorContext,
    clean_unresolved_vars_fn: Callable[[str | None], str | None],
) -> None:
    """Step 5: route the table's DAX measures through the rule translator."""
    _mode = (ctx.llm_config or {}).get("translation_mode", "llm_first")
    _llm_enabled = bool(ctx.llm_config and ctx.llm_config.get("use_llm_fallback"))
    # llm_first (default when LLM enabled): regex runs only as a trivial fast-path;
    # everything non-trivial routes to the skill-corpus LLM translator. Falls back
    # to full regex-primary when the mode is 'regex_first' or the LLM is disabled.
    _trivial_only = _llm_enabled and _mode == "llm_first"
    state.cross_table_translated_count += route_dax_measures(
        state.dax_measures,
        state.table_key,
        ctx,
        _trivial_only,
        _llm_enabled,
        clean_unresolved_vars_fn,
        state.base_names,
        state.translated,
        state.untranslatable,
        state.table_info.group_by_columns,
    )


def route_dax_measures(
    dax_measures: list[dict],
    table_key: str,
    ctx: TableProcessorContext,
    trivial_only: bool,
    llm_enabled: bool,
    clean_unresolved_vars_fn: Callable[[str | None], str | None],
    base_names: set,
    translated: list[TranslationResult],
    untranslatable: list[TranslationResult],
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
            result.skip_reason = _DID_NOT_MATCH_REASON
        if not result.is_translatable:
            untranslatable.append(result)
            if result.category == "cross_table":
                ctx.cross_table_measures.append(result)
            continue
        _settle_rule_sql(result, translated, base_names, clean_unresolved_vars_fn)
        if (
            _file_rule_translation(
                result, translated, untranslatable, base_names, aggregates
            )
            and result.category == "cross_table_translated"
        ):
            cross_table_translated += 1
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


def _settle_rule_sql(
    result: TranslationResult,
    translated: list[TranslationResult],
    base_names: set,
    clean_unresolved_vars_fn: Callable[[str | None], str | None],
) -> None:
    """Clean a rule's SQL, give it a name of its own when another measure holds the view
    name, and get back the DIVIDE alternate the rule dropped where that is safe."""
    result.sql_expr = clean_unresolved_vars_fn(result.sql_expr)
    # Another Power BI measure has this view name ("OT BP" and "OT_BP"): a name of
    # its own, so that neither is lost (a column sum of the name is still merged).
    if any(
        t.measure_name == result.measure_name
        and t.original_name != result.original_name
        for t in translated
    ):
        result.measure_name = free_name(result.measure_name, base_names)
    if result.sql_expr:
        result.sql_expr = with_divide_alternate(result.dax_expression, result.sql_expr)[
            0
        ]


def _file_rule_translation(
    result: TranslationResult,
    translated: list[TranslationResult],
    untranslatable: list[TranslationResult],
    base_names: set,
    aggregates: dict[str, str],
) -> bool:
    """File one rule-translated measure, or refuse it. True when it joined ``translated``."""
    if result.measure_name in base_names:
        if not result.window_spec:
            _record_aggregate(aggregates, result)
        return False
    # A rule's window measure is judged on the finished view, as before: steps
    # 5a-fix and 5a-fix2 still change or drop its window.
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
        return False
    translated.append(result)
    base_names.add(result.measure_name)
    if not result.window_spec and not result.removed_context:
        _record_aggregate(aggregates, result)
    return True


def _record_aggregate(aggregates: dict[str, str], result: TranslationResult) -> None:
    """Remember the measure's SQL when it is one plain aggregate of this view's fact."""
    sql_expr = result.sql_expr
    if sql_expr is not None and plain_aggregate(sql_expr):
        aggregates[result.original_name] = sql_expr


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
