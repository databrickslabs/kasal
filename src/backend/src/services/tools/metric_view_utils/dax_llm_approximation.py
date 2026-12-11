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
one (the model's ``out_of_scope`` is a number that reads outside the view: offered, and the
identifier guard refuses any answer that reads what the view does not have); a measure whose exact
answer a guard rejected (``LLM translation rejected: ...``), offered with that reason so the
answer can keep the guard, which still applies; and a switch on the query's filters the selection
rules could not read (``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE`` combined with ``&&`` /
``||``, or inside an expression), which the exact round never asks about. Nothing translated is
ever offered, and nothing that reads an untranslated measure (``reads_untranslated``).

Dependencies go first (``approximation_rounds``): a measure that reads one with no translation
waits; once that one is placed, its declined readers get one more exact offer, and the rest of
them are offered to the next approximation pass. Each measure is offered once. What happened
stays in the reason: ``approximation declined: ...`` (the model declined again),
``approximation refused: ...`` (a guard), ``not approximated: reads [X] ...`` (never offered).

The time-intelligence gate of the exact round applies here too (period-shift math is declined
unless the reconciliation loop validates it).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Awaitable, Callable, Iterable, Mapping

from . import approximations
from .data_classes import TranslationResult
from .dax_llm_prompt_builders import _build_batch_user_prompt
from .llm_batch_filter_check import borrowed_filter_violation
from .review_drafts import capture as capture_draft
from .review_drafts import model_note

logger = logging.getLogger(__name__)

DECLINED = "LLM declined"
REJECTED = "LLM translation rejected: "
#: The selection rules' refusal of a test they cannot read (``selection_grouping``).
_SELECTION_TESTS = "ISFILTERED/HASONEVALUE/ISINSCOPE"
#: The class of a measure that is not a number a view can approximate (text, formatting).
_NOT_A_MEASURE = frozenset({"display_layer"})
REFUSED = "approximation refused: "
DECLINED_AGAIN = "approximation declined: "
NOT_OFFERED = "not approximated: "
#: Passes of the round: a measure whose dependency was placed in one is offered in the next.
_PASSES = 3
#: What an approximation refused after it was placed is put back to.
_UNDO = (
    "sql_expr",
    "is_translatable",
    "skip_reason",
    "confidence",
    "category",
    "dax_class",
    "explanation",
    "removed_context",
    "approximation",
)
#: Reasons that say the measure is text, a slicer or what-if value, or has no DAX of its own:
#: never offered, whatever the scope (an approximation would be a label or a folded value).
_NOT_A_NUMBER = (
    "FORMAT",
    "Color",
    "display",
    "text literal",
    "conditional text",
    "BLANK() placeholder",
    "SELECTEDVALUE",
    "what-if",
    "slicer parameter",
    "DAX expression not available",
    "EXTERNALMEASURE",
)
_RANKS = re.compile(r"\bRANK(?:X|\.EQ)?\s*\(", re.IGNORECASE)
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
- A DAX that reads another fact table (neither the source nor a join): the closest form may leave
  that fact's part out only when "approximation" names it ("the part from <fact> is not
  included"); without the name it is refused.
- Decline (success=false) when the closest form would be a different business quantity, or the
  measure is text or formatting.
Each object of the JSON ARRAY also carries "approximation": "<one line>" (null when success=false).
"""


def eligible(measure: TranslationResult, scope: str = "refused") -> bool:
    """Whether a measure may be offered to the approximation round (module docstring);
    ``scope``: option ``approximation_scope``."""
    if measure.is_translatable or measure.approximation:
        return False
    if (
        not (measure.dax_expression or "").strip()
        or measure.dax_expression.strip() == "Not available"
    ):
        return False
    reason = measure.skip_reason or ""
    if any(mark in reason for mark in (REFUSED, DECLINED_AGAIN, NOT_OFFERED)):
        return False  # offered once already, or noted as never offered
    if (measure.dax_class or "") in _NOT_A_MEASURE:
        return False
    if _RANKS.search(measure.dax_expression or ""):
        # A rank has no closest form that is still a rank: the model answered with the ranked
        # value, a different business quantity. Ranks go to the static_ranks option instead.
        return False
    if scope == "all":
        # Every gap but text, a slicer or what-if value (a folded parameter) and an external one.
        return not any(word.lower() in reason.lower() for word in _NOT_A_NUMBER)
    return (
        reason.startswith(DECLINED)
        or reason.startswith(REJECTED)
        or _SELECTION_TESTS in reason
    )


def untranslated_read(
    measure: TranslationResult, untranslated: set[str], translated: set[str]
) -> str:
    """The first measure the DAX reads that has no translation in the view (``reads_untranslated``);
    "" when it reads none."""
    own = {measure.original_name.strip().lower()}
    dax = measure.dax_expression or ""
    refs: list[str] = [str(ref).strip().lower() for ref in _REF.findall(dax)]
    bare = {str(ref).strip().lower() for ref in _BARE_REF.findall(dax)}
    for ref in refs:
        if ref not in own and (
            ref in untranslated or (ref in bare and ref not in translated)
        ):
            return ref
    return ""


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
    return bool(untranslated_read(measure, untranslated, translated))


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
        f"- {m.original_name}: {approximations.one_line(m.skip_reason)}"
        for m in measures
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
        # Still declined: the earlier reason stands, with the model's second answer.
        why = approximations.one_line(
            answer.get("error") or answer.get("explanation") or "no closest form"
        )
        measure.skip_reason = f"{previous}; {DECLINED_AGAIN}{why}"
        return False
    text = approximations.one_line(answer.get("approximation"))
    if not text:
        objection = "the answer does not state what differs from the DAX"
        measure.skip_reason = f"{previous}; {REFUSED}{objection}"
        capture_draft(measure, answer.get("sql_expr"), objection, model_note(answer))
        return False
    apply(measure, {**answer, approximations.APPROXIMATING: True}, dict(usage or {}))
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
    offered_names: set[str] | None = None,
    scope: str = "refused",
    measure_dax: Mapping[str, str] | None = None,
) -> set[str]:
    """Offer every eligible measure once to the approximation mode. Returns the lower-case Power
    BI names placed as approximations (their names are added to ``base_names`` by the caller).
    An answer that filters on what only another measure of its call reads is refused
    (``llm_batch_filter_check``; ``measure_dax``: the view's DAX, what a reference justifies).
    ``other_untranslated``: Power BI names of the view's measures with no translation that are
    not in ``measures`` (a what-if reader the parameter route holds back, for one);
    ``translated_names``: Power BI names of the view's translated measures; ``offered_names``:
    the lower-case names offered in an earlier pass (skipped; this pass's are added);
    ``scope``: option ``approximation_scope``."""
    from . import (
        dax_llm_fallback as fallback,  # the endpoint call and the parser live there
    )

    untranslated, translated = _name_sets(
        measures, other_untranslated, translated_names
    )
    done = offered_names if offered_names is not None else set()
    offered = [
        m
        for m in measures
        if eligible(m, scope)
        and _key(m) not in done
        and not reads_untranslated(m, untranslated, translated)
    ]
    done.update(_key(m) for m in offered)
    placed: set[str] = set()
    for start in range(0, len(offered), max(batch_size, 1)):
        batch = offered[start : start + max(batch_size, 1)]
        prompt = _prompt(
            batch, set(base_names), table_context, domain_context, time_intel_enabled
        )
        response = await fallback._call_llm(
            prompt,
            fallback._SYSTEM_PROMPT_BATCH,
            model,
            max_tokens=min(len(batch) * 450 + 800, 16000),
        )
        answers = fallback._parse_batch_response(response.get("content") or "") or []
        by_name = {str(a.get("measure_name", "")).strip().lower(): a for a in answers}
        for measure in batch:
            answer = by_name.get(_key(measure))
            if answer is None:
                answer = {"success": False, "error": "no answer from the endpoint"}
            before = {f: getattr(measure, f) for f in _UNDO}
            if settle(measure, answer, apply, response.get("usage")):
                # A filter of another measure of the call is never part of this one's answer.
                borrowed = borrowed_filter_violation(
                    measure.dax_expression,
                    measure.sql_expr or "",
                    [m.dax_expression for m in batch if m is not measure],
                    measure_dax,
                )
                if borrowed:
                    proposal = measure.sql_expr
                    for name, value in before.items():
                        setattr(measure, name, value)
                    measure.skip_reason = (
                        f"{before['skip_reason']}; {REFUSED}{borrowed}"
                    )
                    capture_draft(measure, proposal, borrowed, model_note(answer))
                    continue
                placed.add(_key(measure))
    if offered:
        logger.info(
            "[DAX_LLM] approximation round for %s: %d of %d declined measure(s) placed as "
            "approximations",
            table_key,
            len(placed),
            len(offered),
        )
    return placed


def _key(measure: TranslationResult) -> str:
    return measure.original_name.strip().lower()


def _name_sets(
    measures: list[TranslationResult],
    other_untranslated: Iterable[str],
    translated_names: Iterable[str],
) -> tuple[set[str], set[str]]:
    """(untranslated, translated) lower-case Power BI names of the view."""
    untranslated = {_key(m) for m in measures if not m.is_translatable}
    untranslated |= {name.strip().lower() for name in other_untranslated}
    translated = {name.strip().lower() for name in translated_names}
    translated |= {_key(m) for m in measures if m.is_translatable}
    return untranslated - translated, translated


def note_unoffered(
    measures: list[TranslationResult],
    other_untranslated: Iterable[str],
    translated_names: Iterable[str],
    scope: str = "refused",
) -> None:
    """The reason of each measure the round could take but never offered: the measure it waits
    for, which has no translation (its closest form would stand a number in for it)."""
    untranslated, translated = _name_sets(
        measures, other_untranslated, translated_names
    )
    for measure in measures:
        if not eligible(measure, scope):
            continue
        waits_for = untranslated_read(measure, untranslated, translated)
        if waits_for:
            measure.skip_reason = (
                f"{measure.skip_reason}; {NOT_OFFERED}reads [{waits_for}], which has no "
                "translation in this view"
            )


async def approximation_rounds(
    measures: list[TranslationResult],
    *,
    base_names: set[str],
    original_to_snake: dict[str, str],
    measure_dax: Mapping[str, str] | None,
    retry_readers: Callable[[set[str]], Awaitable[None]],
    table_key: str,
    model: str,
    table_context: str,
    domain_context: str,
    time_intel_enabled: bool,
    apply: Callable[..., None],
    batch_size: int,
    scope: str = "",
) -> set[str]:
    """The approximation round, dependencies first: each pass offers what it can, the declined
    readers of a measure just placed get one more exact offer (``retry_readers``), and a reader
    still declined is offered to the next pass. Returns the lower-case names placed.
    ``scope``: option ``approximation_scope`` ("" is its default)."""
    scope = scope or approximations.DEFAULT_SCOPE
    offered: set[str] = set()
    placed_all: set[str] = set()
    for _ in range(_PASSES):
        placed = await approximate_declined(
            measures,
            base_names=base_names,
            table_key=table_key,
            model=model,
            table_context=table_context,
            domain_context=domain_context,
            time_intel_enabled=time_intel_enabled,
            apply=apply,
            batch_size=batch_size,
            # The view's measures with no translation (measure_dax holds every one of them).
            other_untranslated=set(measure_dax or {}) - set(original_to_snake),
            translated_names=set(original_to_snake),
            offered_names=offered,
            scope=scope,
            measure_dax=measure_dax,
        )
        if not placed:
            break
        for m in measures:
            if m.is_translatable and _key(m) in placed:
                base_names.add(m.measure_name)
                original_to_snake[m.original_name] = m.measure_name
        placed_all |= placed
        wave = placed
        for _ in range(_PASSES):  # a reader translated now may have readers of its own
            before = set(original_to_snake)
            await retry_readers(wave)
            wave = {name.strip().lower() for name in set(original_to_snake) - before}
            if not wave:
                break
    note_unoffered(
        measures,
        set(measure_dax or {}) - set(original_to_snake),
        set(original_to_snake),
        scope,
    )
    return placed_all
