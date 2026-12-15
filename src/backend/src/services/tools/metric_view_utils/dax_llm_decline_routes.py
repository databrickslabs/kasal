"""A decline names what it cannot express; where Kasal has a route for that, the measure is
offered once more with the route's building block named.

The model answers ``success=false`` with ``"needs": {"kind": ..., "on": ...}`` (the output
contract, ``dax_llm_prompts``). The kinds, and what happens to each:

==================== ================================================================ ============
kind                 route                                                            retried when
==================== ================================================================ ============
filter_removal       the range-all window the pipeline places (``context_removal``)  always
selection_test       a selection parameter of the view on that column                 one matches
parameter            a parameter of the view (``slicer_parameters``, what-if)          one matches
time_intelligence    a window over the period column (rule 5 of the prompt)           validated run
missing_measure      ``MEASURE()`` of the measure, once it is translated              translated
disconnected_table   the total column the source holds (``disconnected_totals``)      column exists
second_fact          none here: a combined view or an approximation                   never
text_or_display      none                                                             never
==================== ================================================================ ============

Each measure is retried at most once. A measure that stays declined keeps the requirement as its
reason (``needs ... on ...``), so a reviewer reads what is missing, not "the LLM declined".
"""

from __future__ import annotations

import logging
import re
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass

from .data_classes import TranslationResult

logger = logging.getLogger(__name__)

DECLINED = "LLM declined"
_KINDS = {
    "filter_removal": "filter-context removal on {on}",
    "selection_test": "ISFILTERED / a selection test on {on}",
    "second_fact": "a second fact, {on}",
    "parameter": "a parameter, {on}",
    "time_intelligence": "time intelligence over {on}",
    "missing_measure": "the measure [{on}]",
    "disconnected_table": "a total over the disconnected table {on}",
    "text_or_display": "text or formatting ({on})",
    "other": "{on}",
}
_ALIASES = {
    "isfiltered": "selection_test",
    "selection": "selection_test",
    "removal": "filter_removal",
    "all": "filter_removal",
    "context_removal": "filter_removal",
    "fact": "second_fact",
    "other_fact": "second_fact",
    "time": "time_intelligence",
    "measure": "missing_measure",
    "disconnected": "disconnected_table",
    "display": "text_or_display",
    "text": "text_or_display",
}
_PARAM_LINE = re.compile(r"^\s{2}(\w+): values", re.MULTILINE)


def _letters(text: str) -> str:
    return re.sub(r"[^0-9a-z]", "", (text or "").lower())


def parse_needs(answer: Mapping[str, object] | None) -> dict[str, str] | None:
    """The structured requirement of a decline (``{"kind", "on"}``), None when it names none."""
    raw = (answer or {}).get("needs")
    if isinstance(raw, list):
        raw = raw[0] if raw else None
    if isinstance(raw, str):
        kind, _, on = raw.partition(":")
        raw = {"kind": kind, "on": on}
    if not isinstance(raw, Mapping):
        return None
    kind = re.sub(
        r"[^a-z_]", "", str(raw.get("kind") or "").strip().lower().replace(" ", "_")
    )
    kind = _ALIASES.get(kind, kind)
    if kind not in _KINDS:
        kind = "other"
    on = str(raw.get("on") or raw.get("target") or "").strip()
    if kind == "other" and not on:
        return None
    return {"kind": kind, "on": on or "?"}


def describe(needs: Mapping[str, str]) -> str:
    """``needs <requirement>``: the line a declined measure's reason carries."""
    return "needs " + _KINDS.get(needs["kind"], "{on}").format(on=needs["on"])


@dataclass(frozen=True)
class RouteInfo:
    """What the routes read of the view: its translated measures (Power BI name -> metric-view
    name), the fact's columns, the LLM context (for the parameter lines), the run's switches.
    """

    translated: Mapping[str, str]
    fact_columns: tuple[str, ...] | None
    table_context: str
    time_intel_enabled: bool
    approximate: bool
    # The metric-view names of the view's translated measures (``base_names``).
    view_names: frozenset[str] = frozenset()


def _parameter(on: str, context: str) -> str | None:
    target = _letters(on.split("[")[-1])
    for match in _PARAM_LINE.finditer(context or ""):
        name = match.group(1)
        if target and (target in _letters(name) or _letters(name) in target):
            return name
    return None


def route(needs: Mapping[str, str], info: RouteInfo) -> tuple[str | None, str]:
    """(the building block to name in the retry, or None; the note kept with the gap)."""
    kind, on = needs["kind"], needs["on"]
    if kind == "filter_removal":
        return (
            f"RANGE-ALL WINDOW ROUTE: the removal of the filter on {on} is placed by the pipeline "
            f"as a range-all window over that dimension. Write the aggregate with NO predicate on "
            f"{on}, keeping every other filter; do not decline for the removal.",
            "",
        )
    if kind in ("selection_test", "parameter"):
        param = _parameter(on, info.table_context)
        if param:
            return (
                f"PARAMETER ROUTE: {on} is read through the view parameter {param} (listed in the "
                f"context): write {param} by its bare name where the DAX reads the selection.",
                "",
            )
        later = "; offered to the approximation round" if info.approximate else ""
        return None, f"no parameter of this view reads {on}{later}"
    if kind == "time_intelligence":
        if info.time_intel_enabled:
            return (
                f"WINDOW ROUTE: write the period shift / to-date total over {on} as a window over "
                "the period column (rule 5 of the SQL rules); the reconciliation validates it.",
                "",
            )
        return (
            None,
            "time intelligence is translated only when the reconciliation validates it",
        )
    if kind == "missing_measure":
        ref = on.strip().strip("[]")
        snake = {k.strip().lower(): v for k, v in info.translated.items()}.get(
            ref.lower()
        )
        # A rule-translated base measure may be in the view's names only: matched by letters.
        snake = snake or {_letters(n): n for n in sorted(info.view_names)}.get(
            _letters(ref)
        )
        if snake:
            return (
                f"MEASURE ROUTE: [{on}] is translated now: reference it as MEASURE({snake}).",
                "",
            )
        return None, f"[{on.strip('[]')}] has no translation in this view"
    if kind == "disconnected_table":
        prefix = f"_kasal_total_{_letters(on)}"
        column = next(
            (
                c
                for c in info.fact_columns or ()
                if _letters(c).startswith(_letters(prefix))
            ),
            None,
        )
        if column:
            return (
                f"DISCONNECTED-TOTAL ROUTE: the total over {on} is the source column {column} "
                f"(the same value on every row): read it as MAX(source.{column}).",
                "",
            )
        return None, f"the source holds no total column for {on}"
    if kind == "second_fact":
        return None, (
            "a view reads one fact: a combined view (multi_fact_views) or an approximation "
            "(approximations: label) can hold it"
        )
    return None, ""


def with_needs(reason: str, needs: Mapping[str, str], note: str = "") -> str:
    """``reason`` (an ``LLM declined ...`` text) with the requirement right after the class."""
    base = describe(needs)
    line = base + (f" ({note})" if note else "")
    if line in reason:
        return reason
    if base in reason:
        return reason.replace(base, line, 1)
    head, sep, tail = reason.partition(" — ")
    return f"{head} — {line}; {tail}" if sep else f"{reason} — {line}"


async def route_declines(
    candidates: Iterable[TranslationResult],
    needs_by_key: Mapping[str, Mapping[str, str]],
    info: RouteInfo,
    ask: Callable[[list[TranslationResult], dict[str, str]], Awaitable[None]],
    batch_size: int,
) -> int:
    """Name each declined measure's requirement in its reason, and retry once (through ``ask``,
    with the route's block as the measure's note) the ones a route exists for. Returns how many
    were retried."""
    retry: list[TranslationResult] = []
    notes: dict[str, str] = {}
    for m in candidates:
        key = m.original_name.strip().lower()
        needs = needs_by_key.get(key)
        if (
            m.is_translatable
            or not needs
            or not (m.skip_reason or "").startswith(DECLINED)
        ):
            continue
        block, note = route(needs, info)
        m.skip_reason = with_needs(m.skip_reason, needs, note)
        if block:
            retry.append(m)
            notes[m.original_name] = block
    for start in range(0, len(retry), max(batch_size, 1)):
        chunk = retry[start : start + max(batch_size, 1)]
        before = {id(m): m.skip_reason for m in chunk}
        await ask(chunk, {m.original_name: notes[m.original_name] for m in chunk})
        for m in chunk:
            if not m.is_translatable:
                kind = needs_by_key[m.original_name.strip().lower()]["kind"]
                m.skip_reason = (
                    f"{m.skip_reason or before[id(m)]}; {kind} route tried once"
                )
    if retry:
        logger.info(
            "[DAX_LLM] %d declined measure(s) retried once through a route", len(retry)
        )
    return len(retry)
