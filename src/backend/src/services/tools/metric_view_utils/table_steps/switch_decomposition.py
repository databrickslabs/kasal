"""Step 6 of the per-table pipeline: SWITCH decompositions from the config, and the DAX
stubs and untranslatable entries they replace or cover."""

from __future__ import annotations

import re
from collections.abc import Callable

from ..data_classes import TranslationResult
from ..utils import to_snake_case
from .context import TableBuildState, TableProcessorContext


def is_real_switch_decomp(entry: object) -> bool:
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


_IDENTITY_RATIO = re.compile(r"^\(?(.*?)\)?\s*/\s*NULLIF\(\(?(\1)\)?,\s*0\)$")


def drop_switch_stubs(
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


def apply_switch_step(
    state: TableBuildState,
    ctx: TableProcessorContext,
    build_switch_measure_fn: Callable[..., TranslationResult],
) -> None:
    """Step 6: build the table's SWITCH measures from the config. Both the list form (the
    original monolith) and the dict form (Kasal's structured one) are read."""
    switch_decomps = ctx.config.get("switch_decompositions", {})
    if state.table_key not in switch_decomps:
        return
    entries = switch_decomps[state.table_key]
    if isinstance(entries, list):
        _apply_list_form(state, ctx, entries, build_switch_measure_fn)
    elif isinstance(entries, dict):
        _apply_dict_form(state, entries)


def _apply_list_form(
    state: TableBuildState,
    ctx: TableProcessorContext,
    entries: list[dict],
    build_switch_measure_fn: Callable[..., TranslationResult],
) -> None:
    """The list form: build each decomposition, then drop the stubs and re-label the gaps
    they cover."""
    dax_translated_names = {m.measure_name for m in state.translated}
    # Names already translated (regex or LLM) as real SQL this run.
    _real_translated = {m.measure_name for m in state.translated if m.sql_expr}
    for defn in entries:
        # A TODO-skeleton decomposition must NOT overwrite a measure the
        # LLM already translated to real SQL at Step 5d. Only rebuild the
        # skeleton when the measure isn't already a real translation.
        if not is_real_switch_decomp(defn) and defn["name"] in _real_translated:
            continue
        if defn["name"] not in state.base_names or defn["name"] in dax_translated_names:
            built = build_switch_measure_fn(
                defn, filter_sets=ctx.translator.filter_sets
            )
            if _keep_switch(built, state.switch_measures, state.untranslatable):
                state.base_names.add(defn["name"])

    # When SWITCH decompositions exist, remove DAX stubs that are:
    # a) identity ratios (num == den -> always 1.0) -- replaced by decomposed measures
    # b) duplicated by a SWITCH measure with same name
    switch_names = {d["name"] for d in entries}
    added = switch_names & {sm.measure_name for sm in state.switch_measures}
    state.translated = drop_switch_stubs(state.translated, state.untranslatable, added)

    # 6b. Reclassify untranslatable DAX measures covered by SWITCH decompositions
    state.untranslatable = _reclassify_covered(state.untranslatable, switch_names)


def _apply_dict_form(state: TableBuildState, entries: dict) -> None:
    """The dict form: each branch with SQL becomes a SWITCH measure."""
    for parent_name, branches in entries.items():
        if not isinstance(branches, dict):
            continue
        for branch_name, branch_config in branches.items():
            snake = to_snake_case(branch_name)
            sql_expr = branch_config.get("sql_expr", "")
            if sql_expr:
                state.switch_measures.append(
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
                state.base_names.add(snake)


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


def _reclassify_covered(
    untranslatable: list[TranslationResult], switch_names: set[str]
) -> list[TranslationResult]:
    """The untranslatable measures, with those a SWITCH decomposition covers relabelled."""
    reclassified = []
    for m in untranslatable:
        m_snake = (
            to_snake_case(m.original_name)
            if hasattr(m, "original_name")
            else m.measure_name
        )
        if m_snake in switch_names:
            m.skip_reason = "Covered by SWITCH decomposition (not a gap)"
        reclassified.append(m)
    return reclassified
