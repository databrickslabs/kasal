"""The result of one benchmark model in one run.

One record is one JSON file. It says how many of a Power BI model's measures
Kasal translated, how many it compared with Power BI, and how many of those
agree, with one line per measure.

A number is ``None`` when the run did not produce it: an offline run reaches
neither a warehouse nor Power BI, so nothing in it is compared. ``None`` is
never an estimate and never zero.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

__all__ = [
    "COMPARED_WITH_POWER_BI",
    "COMPARED_WITH_REFERENCE",
    "COMPARISONS",
    "DEFAULT_BAR_PCT",
    "FAILING_VERDICTS",
    "LABELS",
    "NON_BUSINESS_CLASSES",
    "OFFLINE_LLM_LABEL",
    "RUN_KINDS",
    "SCHEMA_VERSION",
    "UNCLASSIFIED",
    "VERDICTS",
    "BenchmarkRecord",
    "MeasureOutcome",
    "RecordError",
]

SCHEMA_VERSION = 1
#: A measure counts as agreeing with Power BI from this share of its cells on.
DEFAULT_BAR_PCT = 90.0
#: The measure classes that are not business measures. A measure of one of these
#: classes can never be a number a metric view holds: ``display`` is text built
#: for the page (FORMAT, CONCATENATE, a text literal, a colour name, a dynamic
#: title), and ``selected_value`` reads a slicer (SELECTEDVALUE), so its value is
#: a choice made on the page, not a fact of the data. The business figures leave
#: them out; every other figure keeps them. ``display_layer`` is the metric view
#: generator's name for the same class (its ``dax_class``), and the inventories of
#: the customer models carry that name, not ``display``: without it the display
#: measures of such a model were counted as business. Change it here, nowhere else.
NON_BUSINESS_CLASSES = frozenset({"display", "display_layer", "selected_value"})
#: The label of a measure whose class is not known: it counts as a business measure.
UNCLASSIFIED = "unclassified"

MATCHED = "matched"
BELOW_BAR = "below_bar"
NOT_COMPARED = "not_compared"
CHECK_FAILED = "check_failed"
NOT_DEPLOYED = "not_deployed"
NOT_TRANSLATED = "not_translated"
#: Every verdict a measure can have, best first.
VERDICTS = (
    MATCHED,
    BELOW_BAR,
    NOT_COMPARED,
    CHECK_FAILED,
    NOT_DEPLOYED,
    NOT_TRANSLATED,
)
#: Verdicts that say the measure is wrong or missing (``not_compared`` says neither).
FAILING_VERDICTS = frozenset({BELOW_BAR, CHECK_FAILED, NOT_DEPLOYED, NOT_TRANSLATED})

OFFLINE = "offline"
LIVE = "live"
#: Deployed and checked like a live run, compared with reference SQL on the
#: source tables instead of Power BI.
REFERENCE = "reference"
RUN_KINDS = (OFFLINE, LIVE, REFERENCE)
#: What the cells of a comparison were compared with. An answer that names none
#: was compared with Power BI.
COMPARED_WITH_POWER_BI = "power_bi"
COMPARED_WITH_REFERENCE = "reference_sql"
COMPARISONS = (COMPARED_WITH_POWER_BI, COMPARED_WITH_REFERENCE)
#: What a reader must know before reading the numbers of a run of each kind.
LABELS = {
    OFFLINE: "offline, deterministic translation only, not reconciled",
    LIVE: "live: deployed, checked and compared with Power BI",
    REFERENCE: (
        "live: deployed, checked and compared with reference SQL on the source "
        "tables, not with Power BI"
    ),
}
#: An offline run whose generator had its LLM fallback on. ``{endpoint}`` is the
#: model endpoint that was asked; the rules still translate what they can first.
OFFLINE_LLM_LABEL = (
    "offline model definition, LLM translation on ({endpoint}), "
    "not deployed, not reconciled"
)


class RecordError(ValueError):
    """A result file is not a benchmark record this version can read."""


@dataclass(frozen=True)
class MeasureOutcome:
    """What happened to one Power BI measure.

    Attributes:
        name: The measure's name in Power BI.
        measure_class: What kind of DAX it is. From the model's inventory when
            it has one, else the generator's own label, else ``None``.
        verdict: One of ``VERDICTS``.
        match_share: Share of compared cells that agree with Power BI, 0 to
            100. ``None`` when the measure was not compared.
        reason: Why the verdict is not ``matched``, in the tool's words.
        stated_difference: How the translated measure differs from its Power BI measure, as
            the generator states it; ``None`` when it does not (exact), or when it is not known.
        difference_known: Whether the result says it. A result written before the field
            existed does not, and its measures are not called exact either.
        approximation: The measure is the closest form the view holds, not Power BI's
            measure: what differs, as the generator states it; ``None`` when it is not one.
            An approximated measure is never counted exact nor with a stated difference.
    """

    name: str
    measure_class: str | None
    verdict: str
    match_share: float | None = None
    reason: str = ""
    stated_difference: str | None = None
    difference_known: bool = True
    approximation: str | None = None

    @property
    def business(self) -> bool:
        """Whether this is a business measure: its class is not in ``NON_BUSINESS_CLASSES``.

        A measure whose class is unknown is a business measure: leaving it out
        would make the business figure look better than the data supports.
        """
        return self.measure_class not in NON_BUSINESS_CLASSES

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": self.name,
            "class": self.measure_class,
            "verdict": self.verdict,
            "match_share": self.match_share,
            "reason": self.reason,
        }
        if self.difference_known:  # an unknown difference is not written as "none"
            data["stated_difference"] = self.stated_difference
        if (
            self.approximation
        ):  # written only when it is one: older results stay as they were
            data["approximation"] = self.approximation
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "MeasureOutcome":
        verdict = str(data.get("verdict") or "")
        if verdict not in VERDICTS:
            raise RecordError(
                f"measure {data.get('name')!r} has the unknown verdict {verdict!r}"
            )
        return cls(
            name=str(data.get("name") or ""),
            measure_class=_optional_text(data.get("class")),
            verdict=verdict,
            match_share=_optional_number(data.get("match_share")),
            reason=str(data.get("reason") or ""),
            stated_difference=_optional_text(data.get("stated_difference")),
            difference_known="stated_difference" in data,
            approximation=_optional_text(data.get("approximation")),
        )


@dataclass(frozen=True)
class BenchmarkRecord:
    """One model in one run.

    The business figures (``business_*``) and ``by_class`` are computed from
    ``measures`` each time they are read, and a file's copies of them are not
    read back. A result written before they existed therefore gives the same
    figures as one written now, and the gate can compare the two.

    Attributes:
        model: The benchmark model's folder name.
        date: The day of the run, ``YYYY-MM-DD``.
        kasal_commit: The commit of Kasal that ran, or ``None`` when unknown.
        llm_endpoint: The model endpoint that translated DAX, or ``None`` when
            no model was used (the deterministic path) or it is unknown.
        run_kind: ``offline`` or ``live``.
        measures_in_scope: Power BI measures of the model.
        translated: Measures that are in a generated metric view.
        untranslated: Measures that are in none.
        untranslated_by_reason: The untranslated measures counted by reason.
        compared: Measures compared with Power BI. ``None`` offline.
        cells_compared: Cells of those measures that were compared.
        cells_matching: Cells that agree.
        measures_at_or_above_bar: Compared measures at or above ``bar_pct``.
        run_time_seconds: How long the run took, or ``None`` when unknown.
        bar_pct: The bar the verdicts were given with.
        measures: One outcome per measure in scope.
    """

    model: str
    date: str
    kasal_commit: str | None
    llm_endpoint: str | None
    run_kind: str
    measures_in_scope: int
    translated: int
    untranslated: int
    untranslated_by_reason: dict[str, int]
    compared: int | None
    cells_compared: int | None
    cells_matching: int | None
    measures_at_or_above_bar: int | None
    run_time_seconds: float | None
    bar_pct: float = DEFAULT_BAR_PCT
    measures: tuple[MeasureOutcome, ...] = field(default_factory=tuple)

    @property
    def label(self) -> str:
        if self.run_kind == OFFLINE and self.llm_endpoint:
            return OFFLINE_LLM_LABEL.format(endpoint=self.llm_endpoint)
        return LABELS.get(self.run_kind, self.run_kind)

    @property
    def translator(self) -> str:
        """What translated the DAX: the endpoint, or the rules alone."""
        return self.llm_endpoint or "the rules alone (no LLM)"

    @property
    def share_at_bar(self) -> float | None:
        """Share of the measures IN SCOPE that are at or above the bar, 0 to 100.

        Over the measures in scope, not over the compared ones: a run that
        compares fewer measures must not look better for it. ``None`` when
        nothing was compared with Power BI.
        """
        return _share(self.measures_at_or_above_bar, self.measures_in_scope)

    @property
    def business_outcomes(self) -> tuple[MeasureOutcome, ...]:
        """The business measures of the model: every measure but the non-business classes."""
        return tuple(measure for measure in self.measures if measure.business)

    @property
    def business_measures_in_scope(self) -> int:
        return len(self.business_outcomes)

    @property
    def business_translated(self) -> int:
        """Business measures that are in a generated metric view."""
        return sum(m.verdict != NOT_TRANSLATED for m in self.business_outcomes)

    @property
    def business_share_translated(self) -> float | None:
        """Share of the business measures that are translated, 0 to 100."""
        return _share(self.business_translated, self.business_measures_in_scope)

    @property
    def business_measures_at_or_above_bar(self) -> int | None:
        """Business measures at or above the bar; ``None`` when nothing was compared."""
        if self.measures_at_or_above_bar is None:
            return None
        return sum(m.verdict == MATCHED for m in self.business_outcomes)

    @property
    def business_share_at_bar(self) -> float | None:
        """Share of the business measures in scope at or above the bar, 0 to 100."""
        return _share(
            self.business_measures_at_or_above_bar, self.business_measures_in_scope
        )

    @property
    def difference_known(self) -> bool:
        """Whether every translated measure says how it differs from Power BI (a result written
        before the field existed does not)."""
        return all(
            m.difference_known for m in self.measures if m.verdict != NOT_TRANSLATED
        )

    def _difference_split(
        self, outcomes: tuple[MeasureOutcome, ...]
    ) -> tuple[int | None, int | None, int | None]:
        """``(exact, with a stated difference, approximated)`` over the translated measures; the
        three never overlap (an approximation that also states a difference is approximated).
        ``None`` each when this result does not say how its measures differ."""
        translated = [m for m in outcomes if m.verdict != NOT_TRANSLATED]
        if not all(m.difference_known for m in translated):
            return None, None, None
        approximated = sum(1 for m in translated if m.approximation)
        stated = sum(
            1 for m in translated if m.stated_difference and not m.approximation
        )
        return len(translated) - stated - approximated, stated, approximated

    @property
    def translated_exact(self) -> int | None:
        """Translated measures that agree with their Power BI measure by construction (no
        stated difference, no approximation); ``None`` when the result does not say."""
        return self._difference_split(self.measures)[0]

    @property
    def translated_with_stated_difference(self) -> int | None:
        """Translated measures that differ from their Power BI measure in a way the view states
        (a rank over all data, a fixed what-if value, a window correct only at its grain).
        """
        return self._difference_split(self.measures)[1]

    @property
    def translated_approximated(self) -> int | None:
        """Translated measures that are an approximation: the closest form the view holds, not
        Power BI's measure. Part of ``translated``, never of the exact or stated counts.
        """
        return self._difference_split(self.measures)[2]

    @property
    def business_translated_exact(self) -> int | None:
        return self._difference_split(self.business_outcomes)[0]

    @property
    def business_translated_with_stated_difference(self) -> int | None:
        return self._difference_split(self.business_outcomes)[1]

    @property
    def business_translated_approximated(self) -> int | None:
        return self._difference_split(self.business_outcomes)[2]

    @property
    def approximated_at_or_above_bar(self) -> int | None:
        """Approximated measures that agree with Power BI at the bar: which approximations
        hold. ``None`` when nothing was compared."""
        if self.measures_at_or_above_bar is None:
            return None
        return sum(1 for m in self.measures if m.approximation and m.verdict == MATCHED)

    @property
    def by_class(self) -> dict[str, dict[str, Any]]:
        """Per class: whether it is a business class, and its counts.

        Every class is here, the non-business ones too, so that a reader can
        apply a cut of their own. ``at_or_above_bar`` is ``None`` when nothing
        was compared with Power BI.
        """
        groups: dict[str, list[MeasureOutcome]] = {}
        for measure in self.measures:
            groups.setdefault(measure.measure_class or UNCLASSIFIED, []).append(measure)
        compared = self.measures_at_or_above_bar is not None
        ordered = sorted(
            groups, key=lambda label: (label in NON_BUSINESS_CLASSES, label)
        )
        return {
            label: {
                "business": groups[label][0].business,
                "in_scope": len(groups[label]),
                "translated": sum(m.verdict != NOT_TRANSLATED for m in groups[label]),
                "at_or_above_bar": (
                    sum(m.verdict == MATCHED for m in groups[label])
                    if compared
                    else None
                ),
            }
            for label in ordered
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "model": self.model,
            "date": self.date,
            "kasal_commit": self.kasal_commit,
            "llm_endpoint": self.llm_endpoint,
            "run_kind": self.run_kind,
            "label": self.label,
            "bar_pct": self.bar_pct,
            "business_measures_in_scope": self.business_measures_in_scope,
            "business_translated": self.business_translated,
            "business_share_translated": self.business_share_translated,
            "business_measures_at_or_above_bar": self.business_measures_at_or_above_bar,
            "business_share_at_bar": self.business_share_at_bar,
            "business_translated_exact": self.business_translated_exact,
            "business_translated_with_stated_difference": (
                self.business_translated_with_stated_difference
            ),
            "business_translated_approximated": self.business_translated_approximated,
            "measures_in_scope": self.measures_in_scope,
            "translated": self.translated,
            "translated_exact": self.translated_exact,
            "translated_with_stated_difference": self.translated_with_stated_difference,
            "translated_approximated": self.translated_approximated,
            "approximated_at_or_above_bar": self.approximated_at_or_above_bar,
            "untranslated": self.untranslated,
            "untranslated_by_reason": dict(self.untranslated_by_reason),
            "compared": self.compared,
            "cells_compared": self.cells_compared,
            "cells_matching": self.cells_matching,
            "measures_at_or_above_bar": self.measures_at_or_above_bar,
            "share_at_bar": self.share_at_bar,
            "by_class": self.by_class,
            "run_time_seconds": self.run_time_seconds,
            "measures": [measure.to_dict() for measure in self.measures],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "BenchmarkRecord":
        if not isinstance(data, Mapping):
            raise RecordError("a benchmark record is a JSON object")
        version = data.get("schema_version")
        if version != SCHEMA_VERSION:
            raise RecordError(
                f"schema_version is {version!r}; this version reads {SCHEMA_VERSION}"
            )
        run_kind = str(data.get("run_kind") or "")
        if run_kind not in RUN_KINDS:
            raise RecordError(f"run_kind is {run_kind!r}; expected one of {RUN_KINDS}")
        measures = data.get("measures")
        if not isinstance(measures, list):
            raise RecordError("`measures` is missing or not a list")
        by_reason = data.get("untranslated_by_reason")
        return cls(
            model=str(data.get("model") or ""),
            date=str(data.get("date") or ""),
            kasal_commit=_optional_text(data.get("kasal_commit")),
            llm_endpoint=_optional_text(data.get("llm_endpoint")),
            run_kind=run_kind,
            measures_in_scope=_count(data, "measures_in_scope"),
            translated=_count(data, "translated"),
            untranslated=_count(data, "untranslated"),
            untranslated_by_reason=(
                {str(reason): int(count) for reason, count in by_reason.items()}
                if isinstance(by_reason, Mapping)
                else {}
            ),
            compared=_optional_count(data.get("compared")),
            cells_compared=_optional_count(data.get("cells_compared")),
            cells_matching=_optional_count(data.get("cells_matching")),
            measures_at_or_above_bar=_optional_count(
                data.get("measures_at_or_above_bar")
            ),
            run_time_seconds=_optional_number(data.get("run_time_seconds")),
            bar_pct=_optional_number(data.get("bar_pct")) or DEFAULT_BAR_PCT,
            measures=tuple(
                MeasureOutcome.from_dict(item)
                for item in measures
                if isinstance(item, Mapping)
            ),
        )


def _share(part: int | None, whole: int) -> float | None:
    """``part`` of ``whole`` in percent to one decimal; ``None`` when either is missing."""
    if part is None or not whole:
        return None
    return round(100.0 * part / whole, 1)


def _optional_text(value: Any) -> str | None:
    return str(value) if isinstance(value, str) and value.strip() else None


def _optional_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _optional_count(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return int(value)


def _count(data: Mapping[str, Any], name: str) -> int:
    value = _optional_count(data.get(name))
    if value is None:
        raise RecordError(f"`{name}` is missing or not a whole number")
    return value
