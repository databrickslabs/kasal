"""One more exact offer to a measure the model declined, alone, when the decline is not structural.

The exact round of a view (``dax_llm_batch_round``) asks each measure in a family. A decline can
depend on what else was in the call (the other measures, their order, a dependency that was
translated in another family), so a measure the model declined gets ONE more exact offer, alone:
batch context cannot cause the second decline.

Rules (``eligible``):

* the answer was a decline ("LLM declined"), not a refused translation (a refusal already has its
  own retry, ``BatchRound._retry_alone``), and the measure was not already offered once more by a
  decline route (``dax_llm_decline_routes``, "route tried once");
* the class is ``unsupported`` or ``composed``, or the answer gave none. ``display_layer``,
  ``out_of_scope`` and ``architecture_change`` are structural and are not retried;
* the requirement the model named is not a structural one (a second fact, text or display, a
  selection test, a parameter, time intelligence, a disconnected table);
* the reason names none of the measure kinds that are never a number (``_NOT_A_NUMBER``: display,
  what-if, slicer, ``SELECTEDVALUE``...) nor a rank or an external measure.

Keep the best: the retry's answer is applied through the same guards as every answer
(``BatchRound.ask``). A translation stands; a second decline keeps the first decline's state and
records both reasons (``declined twice: ...``).

Each view's round has a budget (``RetryBudget``; ``DECLINE_RETRY_CAP``): the number of retries is
bounded and logged.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass

from .data_classes import TranslationResult

logger = logging.getLogger(__name__)

DECLINED = "LLM declined"
ROUTE_TRIED = "route tried once"
#: Most retries one view's round makes. Each is one call of one measure.
DECLINE_RETRY_CAP = 40
_RETRY_CLASSES = frozenset({"unsupported", "composed", ""})
_STRUCTURAL_KINDS = frozenset(
    {
        "second_fact",
        "text_or_display",
        "selection_test",
        "parameter",
        "time_intelligence",
        "disconnected_table",
    }
)
_STRUCTURAL_WORDS = re.compile(
    r"\b(rank|top n|what-if|what if|display|text|format|isfiltered|selectedvalue|"
    r"slicer|external|externalmeasure)\b",
    re.IGNORECASE,
)
_STATE = (
    "sql_expr",
    "is_translatable",
    "skip_reason",
    "confidence",
    "category",
    "dax_class",
    "explanation",
    "removed_context",
)
_NOTE_CHARS = 240


def snapshot(m: TranslationResult) -> dict[str, object]:
    """The fields an answer may change, so a refused or repeated answer can be undone."""
    return {name: getattr(m, name) for name in _STATE}


def restore(m: TranslationResult, state: Mapping[str, object]) -> None:
    for name, value in state.items():
        setattr(m, name, value)


@dataclass
class RetryBudget:
    """Retries one view's round may still make; ``used`` is what it made (logged). ``cap`` None
    reads ``DECLINE_RETRY_CAP`` at each call."""

    cap: int | None = None
    used: int = 0
    recovered: int = 0

    def limit(self) -> int:
        return DECLINE_RETRY_CAP if self.cap is None else self.cap

    def take(self) -> bool:
        if self.used >= self.limit():
            return False
        self.used += 1
        return True


def _never_a_number(reason: str) -> bool:
    from .dax_llm_approximation import _NOT_A_NUMBER

    low = reason.lower()
    return any(word.lower() in low for word in _NOT_A_NUMBER)


def eligible(m: TranslationResult, needs: Mapping[str, Mapping[str, str]]) -> bool:
    """Whether a declined measure gets its one more exact offer (module docstring)."""
    reason = m.skip_reason or ""
    if m.is_translatable or not reason.startswith(DECLINED) or ROUTE_TRIED in reason:
        return False
    if (m.dax_class or "").strip() not in _RETRY_CLASSES:
        return False
    key = m.original_name.strip().lower()
    kind = (needs.get(key) or {}).get("kind", "")
    if kind in _STRUCTURAL_KINDS:
        return False
    if _STRUCTURAL_WORDS.search(reason) or _never_a_number(reason):
        return False
    return True


def retry_note(first_reason: str) -> str:
    """The line the retry's prompt carries for the measure: why it is asked again."""
    short = " ".join((first_reason or "").split())[:_NOTE_CHARS]
    return (
        f"RETRY: an earlier answer declined this measure ({short}). Answer it alone from its own "
        "DAX: translate it when a UC metric view expression for it exists; otherwise decline "
        "again and name the requirement."
    )


async def retry_declines(
    candidates: list[TranslationResult],
    needs: Mapping[str, Mapping[str, str]],
    ask: Callable[..., Awaitable[None]],
    budget: RetryBudget,
) -> int:
    """Offer each eligible declined measure once more, alone, in ``candidates`` order (the
    caller's order: deterministic). ``ask(batch, notes=..., retry=...)`` is ``BatchRound.ask``.
    Returns how many measures were translated on the retry."""
    picked = [m for m in candidates if eligible(m, needs)]
    for m in picked:
        if not budget.take():
            logger.info(
                "[DAX_LLM] decline retry budget (%d) spent; %d eligible measure(s) not retried",
                budget.limit(),
                len(picked),
            )
            break
        first_reason = m.skip_reason or ""
        before = snapshot(m)
        await ask([m], notes={m.original_name: retry_note(first_reason)}, retry=False)
        if m.is_translatable:
            budget.recovered += 1
            logger.info("[DAX_LLM] %s translated on the decline retry", m.original_name)
            continue
        second = m.skip_reason or "no answer"
        restore(m, before)
        m.skip_reason = f"{first_reason}; declined twice: {second}"
    if budget.used:
        logger.info(
            "[DAX_LLM] decline retries: %d offered, %d translated on the retry (cap %d)",
            budget.used,
            budget.recovered,
            budget.limit(),
        )
    return budget.recovered
