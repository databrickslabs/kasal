"""A selection measure homed on its main fact for approximation (``approximation_homes``).

With ``multi_fact_views: off`` and ``approximation_scope: all`` a measure over several facts is
homed on its main fact (``approximation_homes.rehome``). The selection route
(``slicer_parameters``) used to refuse such a measure on that view as it refuses any selection
measure that reads another fact ("a view reads one fact"), so none was placed. The two paths
agree here:

* The CASE over the parameter is built on the main fact's branches. A branch that reads one of
  the facts the measure was homed away from is dropped: it is ``NULL`` in the view, and the
  measure is an APPROXIMATION whose text names each fact left out ("the part from <fact> is not
  included"), as the LLM approximation round's statements do.
* When a dropped branch is the measure's essence (the branch the parameter's default selects,
  or every branch), no CASE is built: a view whose plain query is NULL is not the measure. The
  measure is then left to the translation ``process_table`` made of it, which for a homed measure
  is the LLM approximation round, and that translation is kept only when its approximation names
  each other fact the measure reads (``unlabelled``).

A measure that was not homed here keeps the cross-fact refusal: a selection branch from another
fact on an ordinary view is still declined. Pure functions; no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping

from .data_classes import TranslationResult
from .slicer_parameter_dax import CaseShape, DispatchDecline, expanded_body
from .slicer_selection_rows import facts_read

NULL_BRANCH = "NULL"


class CrossFactDecline(DispatchDecline):
    """A branch reads another fact than the view's (``slicer_selection_rows.cross_fact_reason``)."""


def _letters(text: str) -> str:
    return re.sub(r"[^0-9a-z]", "", text.lower())


def other_facts(
    dax: str,
    table_key: str,
    by_name: Mapping[str, Mapping[str, object]],
    fact_keys: set[str],
    allowed: Iterable[str] = (),
) -> list[str]:
    """The facts ``dax`` reads besides ``table_key`` and ``allowed``, sorted (empty when not
    known)."""
    found = facts_read(expanded_body(dax), by_name, fact_keys) or set()
    return sorted(found - {table_key} - set(allowed))


def not_included_text(facts: Iterable[str], options: Iterable[str]) -> str:
    """The approximation of a CASE whose ``options`` (their branches read ``facts``) are NULL."""
    names = ", ".join(sorted(set(facts)))
    listed = ", ".join(f"'{value}'" for value in options)
    return (
        f"the part from {names} is not included: the selection {listed} reads it and is "
        "NULL in this view"
    )


class DroppedBranches:
    """The branches of a homed measure's CASE that read another fact, as they are dropped."""

    def __init__(self, facts_of: Callable[[str], list[str]]) -> None:
        self._facts_of = facts_of
        self.options: list[str] = []  # option values ("" stands for the ELSE branch)
        self.facts: set[str] = set()
        self.otherwise = False

    def branch(
        self, value: str | None, text: str, compute: Callable[[str], str]
    ) -> str:
        """``compute(text)``, or ``NULL`` when the branch reads another fact (recorded)."""
        try:
            return compute(text)
        except CrossFactDecline:
            facts = self._facts_of(text)
            if not facts:
                raise
            self.facts.update(facts)
            if value is None:
                self.otherwise = True
            else:
                self.options.append(value)
            return NULL_BRANCH

    def essence_reason(self, shape: CaseShape, default: str | None) -> str:
        """Why the dropped branches are the measure itself ("" when they are not): the branch
        the parameter's default selects, or every branch."""
        if not self.facts:
            return ""
        total = len(shape.options) + (1 if shape.otherwise is not None else 0)
        dropped = len(self.options) + (1 if self.otherwise else 0)
        facts = ", ".join(sorted(self.facts))
        if dropped >= total:
            return f"every branch reads {facts}, another fact than this view's"
        values = [value for value, _ in shape.options]
        default_dropped = (
            default in self.options if default in values else self.otherwise
        )
        if default_dropped:
            return (
                f"the branch the default '{default}' selects reads {facts}, another fact "
                "than this view's: without it the measure is not what Power BI shows"
            )
        return ""

    def text(self) -> str:
        options = [*self.options, *(["(any other)"] if self.otherwise else [])]
        return not_included_text(self.facts, options) if self.facts else ""


def unlabelled(measure: TranslationResult, facts: Iterable[str]) -> str:
    """Why a translation of a homed measure may not be kept ("" when it may): it must be an
    approximation whose text names each fact in ``facts``."""
    wanted = sorted(set(facts))
    if not wanted:
        return ""
    if not measure.approximation:
        return (
            f"reads {', '.join(wanted)}, another fact than this view's, and the translation "
            "is not an approximation saying that part is not included"
        )
    named = _letters(measure.approximation)
    missing = [fact for fact in wanted if _letters(fact) not in named]
    if missing:
        return (
            f"the approximation does not say that the part from {', '.join(missing)} is "
            "not included"
        )
    return ""
