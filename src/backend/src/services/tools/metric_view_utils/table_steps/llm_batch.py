"""The batch side of the LLM fallback (Step 5d): which untranslatable measures are offered
to the LLM, and how its answers are filed back into the table's measures."""

from __future__ import annotations

import logging
from collections.abc import Collection, Iterable

from ..data_classes import TranslationResult
from ..utils import to_snake_case
from .switch_decomposition import is_real_switch_decomp

logger = logging.getLogger(__name__)


def authoritative_switch_names(config: dict, table_key: str) -> set[str]:
    """The SWITCH measures whose customer-validated SQL suppresses the LLM for them.

    ``derive_switch_decompositions`` also emits skeleton entries whose ``raw_expr`` is a
    literal "TODO" placeholder (no real SQL). Those are NOT authoritative, so only a
    decomposition carrying real SQL (structured num/den, or a raw_expr that isn't a TODO
    stub) suppresses the LLM. TODO skeletons fall through.
    """
    _decomp_entries = config.get("switch_decompositions", {}).get(table_key, {})
    if isinstance(_decomp_entries, list):
        return {d.get("name", "") for d in _decomp_entries if is_real_switch_decomp(d)}
    if isinstance(_decomp_entries, dict):
        # dict form: values are per-branch sql_expr maps — treat any present
        # branch SQL as authoritative (Step 6 emits it directly).
        return {k for k, v in _decomp_entries.items() if isinstance(v, dict) and v}
    return set()


def select_llm_batch(
    untranslatable: Iterable[TranslationResult],
    authoritative: Collection[str],
    llm_held: Collection[str],
) -> list[TranslationResult]:
    """The untranslatable measures the LLM is offered: not EXTERNALMEASURE (never translated
    in part), not covered by an authoritative SWITCH decomposition, not held by a route.
    """
    return [
        m
        for m in untranslatable
        if m.category != "external_measure"  # EXTERNALMEASURE: never translated in part
        and m.original_name not in authoritative
        and to_snake_case(m.original_name) not in authoritative
        and m.original_name.strip().lower() not in llm_held
    ]


def apply_llm_results(
    llm_results: Iterable[TranslationResult],
    translated: list[TranslationResult],
    untranslatable: list[TranslationResult],
    base_names: set[str],
    original_to_snake: dict[str, str],
    table_key: str,
) -> list[TranslationResult]:
    """File the LLM's translatable answers: they join ``translated``, their names join
    ``base_names`` and ``original_to_snake``. Returns the untranslatable measures that
    are left (``translated`` is extended in place)."""
    llm_translated = []
    for m in llm_results:
        if m.is_translatable:
            llm_translated.append(m)
            base_names.add(m.measure_name)
            original_to_snake[m.original_name] = m.measure_name
    if not llm_translated:
        return untranslatable
    translated.extend(llm_translated)
    left = [
        m
        for m in untranslatable
        if m.measure_name not in {t.measure_name for t in llm_translated}
    ]
    logger.info(
        "[DAX_LLM] %d measures translated via LLM fallback for %s",
        len(llm_translated),
        table_key,
    )
    return left
