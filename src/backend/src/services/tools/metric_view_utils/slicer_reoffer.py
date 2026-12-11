"""One LLM re-offer to the declined readers of a measure the selection pass just placed.

A measure that reads a selector wrapper (``SWITCH(SELECTEDVALUE(Sel[k]), 1, [A], ...)``) is
placed by ``slicer_parameters.finish_view``, which runs after ``process_table``. The LLM pass
inside ``process_table`` therefore saw the wrapper unplaced, and declined its readers with
"needs the measure [wrapper] ... has no translation in this view". Once the wrapper is placed,
each such reader gets one more offer: the same exact translation the LLM pass makes, with the
placed measure as a legitimate ``MEASURE()`` target.

Bounded: one batch call per view, only with ``use_llm_fallback``, only for LLM-declined
measures whose DAX reads a measure placed in this pass, and no retry of its own
(``_retry_round=False``). A translated reader is moved into the view's measures and inherits the
wrapper's stated difference through ``selection_measures.inherit_differences``, which runs
after every view. Failures are fail-open, as in ``table_processor._llm_fallback_step``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable

from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .dax_llm_fallback import _reads_any, translate_batch_with_llm
from .llm_answer_checks import known_names
from .measure_arithmetic import DivideArgs
from .selection_measures import resolve_dependents
from .dax_translator import DaxTranslator
from .slicer_parameters import ViewSlicerPlan, finish_view
from .slicer_report import SlicerReport
from .table_processor import (
    TableProcessorContext,
    _llm_context,
    _source_column_names,
)
from .utils import run_async

logger = logging.getLogger(__name__)


def settle_selection(
    plan: ViewSlicerPlan,
    spec: MetricViewSpec,
    translator: DaxTranslator,
    slicer_report: SlicerReport,
    ctx: TableProcessorContext,
    table_key: str,
    table_info: TableInfo,
    *,
    resolve_var_chain_fn: Callable[[str], str],
    extract_divide_args_fn: Callable[[str], DivideArgs | None],
) -> None:
    """After ``process_table``: place the view's selection measures (``finish_view``), resolve
    their arithmetic and comparison readers (``resolve_dependents``), then give the LLM-declined
    readers of the placed measures one re-offer (``reoffer_placed_readers``)."""
    placed = finish_view(plan, spec, translator, slicer_report)
    resolve_dependents(
        spec,
        placed,
        resolve_var_chain_fn=resolve_var_chain_fn,
        extract_divide_args_fn=extract_divide_args_fn,
    )
    reoffer_placed_readers(ctx, table_key, table_info, spec, placed)


def _declined_readers(
    spec: MetricViewSpec, placed: Iterable[str], held: Iterable[str]
) -> list[TranslationResult]:
    """Untranslated measures the LLM was offered (its reason says so) that read a placed one."""
    placed_lower = {name.strip().lower() for name in placed if name}
    held_lower = {name.strip().lower() for name in held}
    return [
        m
        for m in spec.untranslatable
        if not m.is_translatable
        and "LLM" in (m.skip_reason or "")
        and m.dax_expression
        and (m.original_name or "").strip().lower() not in held_lower
        and _reads_any(m.dax_expression, placed_lower)
    ]


def reoffer_placed_readers(
    ctx: TableProcessorContext,
    table_key: str,
    table_info: TableInfo,
    spec: MetricViewSpec,
    placed: set[str],
) -> int:
    """Offer the declined readers of ``placed`` (Power BI names) to the LLM once. Returns the
    number translated; translated readers are moved from ``spec.untranslatable`` to
    ``spec.measures``."""
    if not (ctx.llm_config and ctx.llm_config.get("use_llm_fallback")) or not placed:
        return 0
    readers = _declined_readers(spec, placed, ctx.llm_held)
    if not readers:
        return 0
    base_names = {m.measure_name for m in spec.measures if m.is_translatable}
    original_to_snake = {
        m.original_name: m.measure_name for m in spec.measures if m.is_translatable
    }
    names_in_view = [
        str(m.measure_name) for m in [*spec.measures, *spec.untranslatable]
    ]
    measure_dax = {
        m.original_name: m.dax_expression
        for m in [*spec.measures, *spec.untranslatable]
        if m.dax_expression
    }
    table_context = _llm_context(
        ctx, table_key, table_info, table_info.source_table, spec.joins
    )
    try:
        answers = run_async(
            translate_batch_with_llm(
                measures=readers,
                table_key=table_key,
                base_names=base_names,
                original_to_snake=original_to_snake,
                model=ctx.llm_config.get("llm_model", "databricks-claude-sonnet-4-5"),
                table_context=table_context,
                domain_context=(ctx.llm_config or {}).get("domain_context", ""),
                time_intel_enabled=bool(
                    (ctx.llm_config or {}).get("reconciliation_active")
                ),
                view_columns=frozenset(
                    c.lower() for c in _source_column_names(table_info)
                ),
                measure_dax=measure_dax,
                known_names=known_names(
                    table_key,
                    spec.joins,
                    ctx.mquery_tables,
                    ctx.source_columns,
                    [*base_names, *names_in_view, *placed],
                ),
                _retry_round=False,
            )
        )
    except Exception as exc:  # noqa: BLE001 — fail-open, as table_processor's LLM step: an LLM error never blocks the view
        logger.warning(
            "[DAX_LLM] re-offer of slicer readers failed for %s: %s", table_key, exc
        )
        return 0
    translated = [m for m in answers if m.is_translatable]
    if not translated:
        return 0
    # Answers update the reader objects in place; remove those by identity, then add the
    # translated ones once.
    done = {id(m) for m in readers if m.is_translatable}
    spec.untranslatable[:] = [m for m in spec.untranslatable if id(m) not in done]
    spec.measures.extend(translated)
    logger.info(
        "[DAX_LLM] %d declined reader(s) of a placed selector measure translated in %s",
        len(translated),
        table_key,
    )
    return len(translated)
