"""The LLM fallback's approximation round (option ``approximations: label``; ``approximations.py``).

After the exact round (``dax_llm_fallback.translate_batch_with_llm``), a measure the model declined
because it has no exact metric-view form is offered once more, in a second prompt mode: write the
closest SQL, and state in one line what differs from the DAX. The answer is placed as an
approximation only when

* it states what differs (``approximation``, non-empty): an answer without the statement is refused;
* it passes every guard an exact answer passes (``dax_llm_fallback._apply_parsed``): DAX left in the
  SQL, unknown columns or identifiers, a folded what-if value, a bare constant for a non-constant
  DAX, a referenced measure's filter dropped, DIVIDE's alternate dropped, an aggregate inside an
  aggregate. A guard failure stays a refusal, with its reason.

What may be approximated: a measure the model DECLINED (``LLM declined ...``) other than a display
or out-of-scope one, and a switch on the query's filters the selection rules could not read
(``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE`` combined with ``&&`` / ``||``, or inside an
expression), which the exact round never asks about. A measure whose answer a guard rejected in the
exact round is not offered again: its refusal stands. Nothing translated is ever offered, and
nothing that reads an untranslated measure (``reads_untranslated``).

The time-intelligence gate of the exact round applies here too (period-shift math is declined
unless the reconciliation loop validates it).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable, Mapping

from . import approximations
from .data_classes import TranslationResult
from .dax_llm_prompt_builders import _build_batch_user_prompt

logger = logging.getLogger(__name__)

DECLINED = "LLM declined"
REJECTED = "LLM translation rejected: "
#: The selection rules' refusal of a test they cannot read (``selection_grouping``).
_SELECTION_TESTS = "ISFILTERED/HASONEVALUE/ISINSCOPE"
#: Classes that are not a number a view can approximate.
_NOT_A_MEASURE = frozenset({"display_layer", "out_of_scope"})
REFUSED = "approximation refused: "
_REF = re.compile(r"\[([^\]]+)\]")
#: An unqualified ``[Name]``: a measure reference in DAX (a column is written ``Table[col]``).
_BARE_REF = re.compile(r"(?<![\w'\]\)])\[([^\]]+)\]")

APPROXIMATION_MODE = """

## APPROXIMATION MODE (these measures were declined: no exact metric-view form)
The measures above could not be translated EXACTLY. For each, write the CLOSEST Spark SQL a UC metric
view measure can hold, and say in ONE line, in "approximation", what differs from the DAX: which
context or filter is not reproduced, and where the values agree (for example "ALLSELECTED read as
ALL: equal where no slicer filters Date" or "TODAY() read as the latest date in the data").
- "approximation" is REQUIRED with success=true; an answer without it is refused.
- Every rule above still holds: use only the listed columns and MEASURE() names; never fold a
  what-if or slicer value into a number; never return a bare number for a DAX that is not a
  constant; keep the filters of a referenced measure; keep DIVIDE's alternate result; never nest an
  aggregate inside another; leave no DAX function in the SQL.
- Decline (success=false) when the closest form would be a different business quantity, or the
  measure is text or formatting.
Each object of the JSON ARRAY also carries "approximation": "<one line>" (null when success=false).
"""


def eligible(measure: TranslationResult) -> bool:
    """Whether a measure may be offered to the approximation round (module docstring)."""
    if measure.is_translatable or measure.approximation:
        return False
    if not (measure.dax_expression or "").strip() or measure.dax_expression.strip() == "Not available":
        return False
    reason = measure.skip_reason or ""
    if reason.startswith(REJECTED) or REFUSED in reason:
        return False
    if (measure.dax_class or "") in _NOT_A_MEASURE:
        return False
    return reason.startswith(DECLINED) or _SELECTION_TESTS in reason


def reads_untranslated(
    measure: TranslationResult, untranslated: set[str], translated: set[str]
) -> bool:
    """Whether the DAX reads a measure that has no translation in the view: a ``'T'[Name]`` or
    ``[Name]`` of a known untranslated measure, or a bare ``[Name]`` (a measure reference) that is
    no translated measure of the view. Such a measure is not offered: its closest form would put a
    number of the model's own in place of the missing measure (a what-if value read as 0 was the
    case found), which is a folded value, not an approximation. Once the measure it reads is
    translated or approximated, it is offered again in exact mode and inherits the label
    (``approximations.inherit``)."""
    own = {measure.original_name.strip().lower()}
    dax = measure.dax_expression or ""
    refs = {ref.strip().lower() for ref in _REF.findall(dax)} - own
    bare = {ref.strip().lower() for ref in _BARE_REF.findall(dax)} - own
    return bool(refs & untranslated or bare - translated)


def _prompt(
    measures: list[TranslationResult],
    base_names: set[str],
    table_context: str,
    domain_context: str,
    time_intel_enabled: bool,
) -> str:
    """The exact round's batch prompt (same context, same rules), each measure's earlier
    refusal, and the approximation directive."""
    base = _build_batch_user_prompt(
        measures, base_names, table_context, None, domain_context, time_intel_enabled
    )
    earlier = "\n".join(
        f"- {m.original_name}: {approximations.one_line(m.skip_reason)}" for m in measures
    )
    return f"{base}\n\n## Why each was not translated exactly\n{earlier}{APPROXIMATION_MODE}"


def settle(
    measure: TranslationResult,
    answer: Mapping[str, object],
    apply: Callable[..., None],
    usage: Mapping[str, object] | None = None,
) -> bool:
    """Place one answer as an approximation, or keep the measure a gap with its reason. Returns
    whether it was placed."""
    previous = measure.skip_reason
    if not (answer.get("success") and answer.get("sql_expr")):
        measure.skip_reason = previous  # still declined: the earlier reason stands
        return False
    text = approximations.one_line(answer.get("approximation"))
    if not text:
        measure.skip_reason = (
            f"{previous}; {REFUSED}the answer does not state what differs from the DAX"
        )
        return False
    apply(measure, dict(answer), dict(usage or {}))
    if not measure.is_translatable:
        violation = (measure.skip_reason or "").removeprefix(REJECTED)
        measure.skip_reason = f"{previous}; {REFUSED}{violation}"
        return False
    measure.approximation = text
    return True


async def approximate_declined(
    measures: list[TranslationResult],
    *,
    base_names: set[str],
    table_key: str,
    model: str,
    table_context: str,
    domain_context: str,
    time_intel_enabled: bool,
    apply: Callable[..., None],
    batch_size: int,
    other_untranslated: Iterable[str] = (),
    translated_names: Iterable[str] = (),
) -> set[str]:
    """Offer every eligible measure once to the approximation mode. Returns the lower-case Power
    BI names placed as approximations (their names are added to ``base_names`` by the caller).
    ``other_untranslated``: Power BI names of the view's measures with no translation that are
    not in ``measures`` (a what-if reader the parameter route holds back, for one);
    ``translated_names``: Power BI names of the view's translated measures."""
    from . import dax_llm_fallback as fallback  # the endpoint call and the parser live there

    untranslated = {m.original_name.strip().lower() for m in measures if not m.is_translatable}
    untranslated |= {name.strip().lower() for name in other_untranslated}
    translated = {name.strip().lower() for name in translated_names}
    translated |= {m.original_name.strip().lower() for m in measures if m.is_translatable}
    offered = [
        m
        for m in measures
        if eligible(m) and not reads_untranslated(m, untranslated, translated)
    ]
    placed: set[str] = set()
    for start in range(0, len(offered), max(batch_size, 1)):
        batch = offered[start : start + max(batch_size, 1)]
        prompt = _prompt(batch, set(base_names), table_context, domain_context, time_intel_enabled)
        response = await fallback._call_llm(
            prompt,
            fallback._SYSTEM_PROMPT_BATCH,
            model,
            max_tokens=min(len(batch) * 450 + 800, 16000),
        )
        answers = fallback._parse_batch_response(response.get("content") or "") or []
        by_name = {
            str(a.get("measure_name", "")).strip().lower(): a for a in answers
        }
        for measure in batch:
            answer = by_name.get(measure.original_name.strip().lower())
            if answer is not None and settle(measure, answer, apply, response.get("usage")):
                placed.add(measure.original_name.strip().lower())
    if offered:
        logger.info(
            "[DAX_LLM] approximation round for %s: %d of %d declined measure(s) placed as "
            "approximations",
            table_key,
            len(placed),
            len(offered),
        )
    return placed
