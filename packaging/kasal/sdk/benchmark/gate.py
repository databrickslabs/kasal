"""The regression gate: is a new benchmark result worse than the previous one?

A new result fails the gate when, for the same model:

- the number of untranslated measures rose;
- a measure that was in a metric view is in none now;
- the share of measures at or above the bar fell by more than the margin
  (default 2 points);
- a measure that matched Power BI no longer does.

The last two need both results to be compared with Power BI. A previous
result that was compared and a new one that was not cannot be told apart from
a regression, so that fails too, with one message that says so.

A measure that changed class between the two results is not a regression: the
gate does not judge the class. It is named in the notes, because it moves the
measure in or out of the business figures, which count the measures of the
two results differently.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from kasal.sdk.benchmark.record import (
    MATCHED,
    NOT_TRANSLATED,
    UNCLASSIFIED,
    BenchmarkRecord,
    MeasureOutcome,
)

__all__ = [
    "DEFAULT_MARGIN_POINTS",
    "GateResult",
    "Regression",
    "class_changes",
    "compare",
    "compare_runs",
    "difference_changes",
]

DEFAULT_MARGIN_POINTS = 2.0
_NAMES_SHOWN = 10


@dataclass(frozen=True)
class Regression:
    """One way the new result is worse.

    Attributes:
        model: The benchmark model.
        rule: ``untranslated_rose``, ``measure_lost``, ``exact_became_approximated``,
            ``share_at_bar_fell``, ``measure_regressed``, ``not_comparable`` or
            ``model_missing``.
        message: What changed, with the numbers of both results.
        measure: The measure concerned, for the rules about one measure.
    """

    model: str
    rule: str
    message: str
    measure: str | None = None


@dataclass(frozen=True)
class GateResult:
    """The gate over every model of a run.

    Attributes:
        regressions: Empty when the gate passes.
        notes: What was not compared and why (a model with no previous result).
    """

    regressions: tuple[Regression, ...]
    notes: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return not self.regressions


def _listed(names: list[str]) -> str:
    shown = ", ".join(names[:_NAMES_SHOWN])
    more = len(names) - _NAMES_SHOWN
    return f"{shown} and {more} more" if more > 0 else shown


def _scope_phrase(before: MeasureOutcome, after: MeasureOutcome) -> str:
    if before.business and not after.business:
        return "it leaves the business scope"
    if after.business and not before.business:
        return "it enters the business scope"
    if after.business:
        return "it stays in the business scope"
    return "it stays out of the business scope"


def class_changes(new: BenchmarkRecord, previous: BenchmarkRecord) -> list[str]:
    """One note per measure, in both results of one model, whose class differs.

    Raises:
        ValueError: the two records are of different models.
    """
    if new.model != previous.model:
        raise ValueError(
            f"cannot compare the model {new.model!r} with {previous.model!r}"
        )
    before = {measure.name: measure for measure in previous.measures}
    notes: list[str] = []
    for measure in new.measures:
        old = before.get(measure.name)
        if old is None or old.measure_class == measure.measure_class:
            continue
        notes.append(
            f"{new.model}: the measure {measure.name!r} changed class from "
            f"{old.measure_class or UNCLASSIFIED} to "
            f"{measure.measure_class or UNCLASSIFIED}; "
            f"{_scope_phrase(old, measure)}"
        )
    return notes


def difference_changes(new: BenchmarkRecord, previous: BenchmarkRecord) -> list[str]:
    """One note per translated measure that moved from exact (no stated difference) to a stated
    difference. Not a regression: the measure is translated either way, and the view now says how it
    differs. A result without the field says nothing, and is not compared.

    Raises:
        ValueError: the two records are of different models.
    """
    if new.model != previous.model:
        raise ValueError(
            f"cannot compare the model {new.model!r} with {previous.model!r}"
        )
    before = {measure.name: measure for measure in previous.measures}
    notes: list[str] = []
    for measure in new.measures:
        old = before.get(measure.name)
        if old is None or not old.difference_known or not measure.difference_known:
            continue
        if old.verdict == NOT_TRANSLATED or measure.verdict == NOT_TRANSLATED:
            continue
        if old.stated_difference is None and measure.stated_difference:
            notes.append(
                f"{new.model}: the measure {measure.name!r} moved from exact to a stated "
                f"difference ({measure.stated_difference}); not a regression"
            )
    return notes


def compare(
    new: BenchmarkRecord,
    previous: BenchmarkRecord,
    *,
    margin_points: float = DEFAULT_MARGIN_POINTS,
) -> list[Regression]:
    """The regressions of ``new`` against ``previous``; empty when there is none.

    Args:
        new: The result to judge.
        previous: The last committed result of the same model.
        margin_points: How far the share at the bar may fall, in points.

    Raises:
        ValueError: the two records are of different models.
    """
    if new.model != previous.model:
        raise ValueError(
            f"cannot compare the model {new.model!r} with {previous.model!r}"
        )
    model = new.model
    found: list[Regression] = []
    now = {measure.name: measure for measure in new.measures}

    if new.untranslated > previous.untranslated:
        before = {m.name for m in previous.measures if m.verdict == NOT_TRANSLATED}
        newly = [
            m.name
            for m in new.measures
            if m.verdict == NOT_TRANSLATED and m.name not in before
        ]
        detail = f" (newly untranslated: {_listed(newly)})" if newly else ""
        found.append(
            Regression(
                model,
                "untranslated_rose",
                f"{model}: untranslated measures rose from {previous.untranslated} "
                f"to {new.untranslated}{detail}",
            )
        )

    for old in previous.measures:
        if old.verdict == NOT_TRANSLATED:
            continue
        current = now.get(old.name)
        if current is None:
            found.append(
                Regression(
                    model,
                    "measure_lost",
                    f"{model}: the measure {old.name!r} was in a metric view and is "
                    "not in the new result at all",
                    old.name,
                )
            )
        elif current.verdict == NOT_TRANSLATED:
            reason = f": {current.reason}" if current.reason else ""
            found.append(
                Regression(
                    model,
                    "measure_lost",
                    f"{model}: the measure {old.name!r} was in a metric view and is "
                    f"not translated now{reason}",
                    old.name,
                )
            )
        elif (
            current.approximation
            and not old.approximation
            and old.difference_known
            and not old.stated_difference
        ):
            # An approximation never replaces an exact translation: one that did lost exactness.
            found.append(
                Regression(
                    model,
                    "exact_became_approximated",
                    f"{model}: the measure {old.name!r} was exact and is an approximation "
                    f"now ({current.approximation})",
                    old.name,
                )
            )

    if previous.share_at_bar is not None and new.share_at_bar is None:
        found.append(
            Regression(
                model,
                "not_comparable",
                f"{model}: the previous result was compared with Power BI "
                f"({previous.label}) and the new one was not ({new.label}), so it "
                "cannot show that nothing got worse",
            )
        )
        return found
    if previous.share_at_bar is None or new.share_at_bar is None:
        return found
    if previous.run_kind != new.run_kind:
        found.append(
            Regression(
                model,
                "not_comparable",
                f"{model}: the previous result is labelled {previous.label!r} and "
                f"the new one {new.label!r}; their shares measure different things",
            )
        )
        return found
    if new.bar_pct != previous.bar_pct:
        found.append(
            Regression(
                model,
                "not_comparable",
                f"{model}: the bar changed from {previous.bar_pct:g} % to "
                f"{new.bar_pct:g} %, so the two shares do not measure the same thing",
            )
        )
        return found

    fall = previous.share_at_bar - new.share_at_bar
    if fall > margin_points:
        found.append(
            Regression(
                model,
                "share_at_bar_fell",
                f"{model}: the share of measures at or above the {new.bar_pct:g} % "
                f"bar fell from {previous.share_at_bar:g} % to {new.share_at_bar:g} % "
                f"({fall:.1f} points; the margin is {margin_points:g})",
            )
        )
    for old in previous.measures:
        current = now.get(old.name)
        # A measure that is gone or untranslated is already listed above.
        if old.verdict != MATCHED or current is None:
            continue
        if current.verdict in (MATCHED, NOT_TRANSLATED):
            continue
        share = (
            f" at {current.match_share:g} %" if current.match_share is not None else ""
        )
        reason = f": {current.reason}" if current.reason else ""
        found.append(
            Regression(
                model,
                "measure_regressed",
                f"{model}: the measure {old.name!r} matched Power BI and is now "
                f"{current.verdict}{share}{reason}",
                old.name,
            )
        )
    return found


def compare_runs(
    new: Mapping[str, BenchmarkRecord],
    previous: Mapping[str, BenchmarkRecord],
    *,
    margin_points: float = DEFAULT_MARGIN_POINTS,
) -> GateResult:
    """The gate over two runs, each ``{model: record}``.

    A model of the previous run that the new run has no result for is a
    regression. A model that is new has nothing to be compared with: it is
    named in ``notes`` and does not fail the gate. So is a model whose two
    results were not translated by the same thing (the rules alone, or a model
    endpoint): the rules are applied all the same, and the reader is told. A
    measure that changed class is named in ``notes`` too.
    """
    regressions: list[Regression] = []
    notes: list[str] = []
    for model in sorted(previous):
        if model not in new:
            regressions.append(
                Regression(
                    model,
                    "model_missing",
                    f"{model}: the previous run has a result and the new run has none",
                )
            )
    for model in sorted(new):
        if model not in previous:
            notes.append(f"{model}: no previous result, nothing to compare with")
            continue
        if new[model].translator != previous[model].translator:
            notes.append(
                f"{model}: the previous result was translated by "
                f"{previous[model].translator} and the new one by "
                f"{new[model].translator}; a difference between the two can come "
                "from the translation model and not from a change of the code"
            )
        notes += class_changes(new[model], previous[model])
        notes += difference_changes(new[model], previous[model])
        regressions += compare(new[model], previous[model], margin_points=margin_points)
    return GateResult(tuple(regressions), tuple(notes))
