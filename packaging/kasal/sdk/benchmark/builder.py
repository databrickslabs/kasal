"""Build a benchmark record from what the tools of a run answered.

Every number is read from a named field of a tool's answer. Nothing is
estimated: a field the run does not hold leaves its number ``None``.

=========================  ==================================================
Record field               Read from
=========================  ==================================================
``measures_in_scope``      generator answer, ``measures_with_dax``: the Power
                           BI measures it was given, counted by name
``translated``             generator answer: a measure counts when
                           ``resolved_measures_by_table`` holds it (by
                           ``original_name``, or by the same ``measure_name``
                           when the generator merged it with a column sum) and
                           that name is a measure of the view in ``yaml``
``untranslated`` and its   the measures in scope that are in no view. The
reasons                    reason is ``untranslatable_items[].skip_reason``,
                           else the entry of ``limitations.measure_allocation``
                           (``cross_fact``, ``broken``, ``ambiguous``)
``not_deployed``           deployer answer (mode ``deploy``),
                           ``deployment_results.<table>.status``; or, when the
                           generator deployed the views itself to compare them,
                           the last entry of its ``cycles``:
                           ``deploy_failures.<table>`` (the view did not
                           deploy) and ``deploy_healed.<table>`` (a measure
                           was taken out so that the view could deploy)
``check_failed``           deployer answer (mode ``check``),
                           ``results.<table>.per_measure.<measure>.status``
``compared``, the cells    reconciliation answer,
and ``match_share``        ``views.<view>.measures.<measure>``:
                           ``pct_aligned``, ``cells_total``, ``cells_aligned``
``stated_difference``      the same row: how the view's measure differs from
                           its Power BI measure, as the generator states it
                           (``None`` = exact; absent = unknown, an old answer)
``approximation``          the same row: the measure is the closest form the
                           view holds, not an exact translation (absent: not
                           an approximation; it is never counted as exact)
``class``                  the model's ``inventory.json`` (``measures``), else
                           ``untranslatable_items[].dax_class`` or ``category``
=========================  ==================================================

The generator's own totals (``stats``, the summary of ``migration_report``)
are not used: they count column sums and helper measures, and they leave out
the measures that were placed on no table.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

import yaml

from kasal.sdk.benchmark.record import (
    BELOW_BAR,
    CHECK_FAILED,
    COMPARED_WITH_POWER_BI,
    COMPARED_WITH_REFERENCE,
    COMPARISONS,
    DEFAULT_BAR_PCT,
    FAILING_VERDICTS,
    LIVE,
    MATCHED,
    NOT_COMPARED,
    NOT_DEPLOYED,
    NOT_TRANSLATED,
    OFFLINE,
    REFERENCE,
    BenchmarkRecord,
    MeasureOutcome,
)

__all__ = [
    "BuildError",
    "Placement",
    "build_record",
    "measures_in_scope",
    "placements_of",
]

_REASON_CHARS = 200
_NOT_DEPLOYED_STATUSES = frozenset({"error", "failed", "fail", "skipped"})
_NO_REASON = "in no generated view; the generator's answer gives no reason"
_HEALED_MEASURE = re.compile(r"^measure\s+(\S+)")


class BuildError(ValueError):
    """The answers given do not hold what a record is built from."""


@dataclass(frozen=True)
class Placement:
    """Where one Power BI measure sits: a table's view and its name there, and how the view's
    measure differs from it (``None``: not stated; ``known`` false when the answer predates it)."""

    table: str
    measure: str
    stated_difference: str | None = None
    known: bool = True
    approximation: str | None = None


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _items(value: Any) -> list[Any]:
    return list(value) if isinstance(value, (list, tuple)) else []


def _short(text: Any) -> str:
    return " ".join(str(text or "").split())[:_REASON_CHARS]


def _optional_text(value: Any) -> str | None:
    return str(value) if isinstance(value, str) and value.strip() else None


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _view_measure_names(definition: Any) -> set[str]:
    """The measure names of one metric-view definition; empty when it cannot be read."""
    if not isinstance(definition, str):
        return set()
    try:
        parsed = yaml.safe_load(definition)
    except yaml.YAMLError:
        return set()
    return {
        str(measure["name"])
        for measure in _items(_mapping(parsed).get("measures"))
        if isinstance(measure, Mapping) and measure.get("name")
    }


def measures_in_scope(generator: Mapping[str, Any]) -> list[tuple[str, str]]:
    """``(Power BI name, name the generator was given for the view)``, once per measure."""
    found: dict[str, str] = {}
    for item in _items(generator.get("measures_with_dax")):
        entry = _mapping(item)
        name = str(entry.get("original_name") or entry.get("measure_name") or "")
        if name and name not in found:
            found[name] = str(entry.get("measure_name") or "")
    return list(found.items())


def placements_of(generator: Mapping[str, Any]) -> dict[str, list[Placement]]:
    """Per name (a Power BI name or a view measure name): where it is in a view."""
    definitions = _mapping(generator.get("yaml"))
    placed: dict[str, list[Placement]] = {}
    resolved = _mapping(generator.get("resolved_measures_by_table"))
    for table, rows in resolved.items():
        written = _view_measure_names(definitions.get(table))
        for row in _items(rows):
            entry = _mapping(row)
            measure = str(entry.get("measure_name") or "")
            # A helper the generator added for a part of another measure is
            # not a Power BI measure.
            if not measure or measure not in written or entry.get("helper_of"):
                continue
            place = Placement(
                str(table),
                measure,
                _optional_text(entry.get("stated_difference")),
                "stated_difference" in entry,
                _optional_text(entry.get("approximation")),
            )
            for key in {str(entry.get("original_name") or ""), measure} - {""}:
                placed.setdefault(key, []).append(place)
    return placed


def _untranslated_reasons(generator: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    """``{Power BI measure: (reason, the generator's class label)}``."""
    reasons: dict[str, tuple[str, str]] = {}
    for item in _items(generator.get("untranslatable_items")):
        entry = _mapping(item)
        name = str(entry.get("original_name") or "")
        reason = _short(entry.get("skip_reason"))
        if name and reason and name not in reasons:
            label = str(entry.get("dax_class") or entry.get("category") or "")
            reasons[name] = (reason, label)
    allocation = _mapping(
        _mapping(generator.get("limitations")).get("measure_allocation")
    )
    for item in _items(allocation.get("cross_fact")):
        entry = _mapping(item)
        facts = ", ".join(str(fact) for fact in _items(entry.get("facts")))
        reasons.setdefault(
            str(entry.get("measure") or ""),
            (f"cross-fact: its columns span the tables {facts}", ""),
        )
    for item in _items(allocation.get("broken")):
        entry = _mapping(item)
        columns = ", ".join(str(c) for c in _items(entry.get("unknown_columns")))
        reasons.setdefault(
            str(entry.get("measure") or ""),
            (f"reads columns that are in no table of the input: {columns}", ""),
        )
    for item in _items(allocation.get("ambiguous")):
        entry = _mapping(item)
        reasons.setdefault(
            str(entry.get("measure") or ""),
            ("ambiguous: more than one table holds every column it reads", ""),
        )
    reasons.pop("", None)
    return reasons


def _last_cycle(generator: Mapping[str, Any]) -> Mapping[str, Any]:
    """The last deploy-and-compare cycle of a generator that compared its views itself."""
    cycles = _items(generator.get("cycles"))
    return _mapping(cycles[-1]) if cycles else {}


def _removed_on_deploy(generator: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    """``{Power BI measure: (reason, "")}`` for measures taken out so a view could deploy."""
    healed = _mapping(_last_cycle(generator).get("deploy_healed"))
    removed: dict[tuple[str, str], str] = {}
    for table, notes in healed.items():
        for note in _items(notes):
            found = _HEALED_MEASURE.match(str(note))
            if found:
                removed[(str(table), found.group(1))] = _short(note)
    reasons: dict[str, tuple[str, str]] = {}
    resolved = _mapping(generator.get("resolved_measures_by_table"))
    for table, rows in resolved.items():
        for row in _items(rows):
            entry = _mapping(row)
            note = removed.get((str(table), str(entry.get("measure_name") or "")))
            name = str(entry.get("original_name") or "")
            if note and name and not entry.get("helper_of"):
                reasons[name] = (f"removed so that its view could deploy: {note}", "")
    return reasons


def _view_keys(generator: Mapping[str, Any], table: str) -> list[str]:
    """The names one table's view can go by in another tool's answer."""
    view = str(
        _mapping(_mapping(generator.get("specs_summary")).get(table)).get("view_name")
        or ""
    )
    return [key for key in (table, view) if key]


def _reconciled(
    views: Mapping[str, Any], keys: Iterable[str], measure: str
) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """``(the view's report, the measure's entry in it)``; empty when there is none."""
    wanted = list(keys)
    for name, report in views.items():
        short = str(name).rsplit(".", 1)[-1]
        if str(name) in wanted or short in wanted:
            body = _mapping(report)
            return body, _mapping(_mapping(body.get("measures")).get(measure))
    return {}, {}


def _match_share(entry: Mapping[str, Any]) -> float | None:
    share = _number(entry.get("pct_aligned"))
    total = _number(entry.get("cells_total"))
    if share is None and total:
        share = 100.0 * (_number(entry.get("cells_aligned")) or 0.0) / total
    return None if share is None else round(share, 1)


@dataclass(frozen=True)
class _Judged:
    outcome: MeasureOutcome
    cells_compared: int = 0
    cells_matching: int = 0


class _Judge:
    """Gives one placed measure its verdict from the deploy, check and comparison answers."""

    def __init__(
        self,
        generator: Mapping[str, Any],
        deploy: Mapping[str, Any] | None,
        check: Mapping[str, Any] | None,
        reconciliation: Mapping[str, Any] | None,
        bar_pct: float,
    ) -> None:
        self._generator = generator
        self._deployed = _mapping(_mapping(deploy).get("deployment_results"))
        self._failures = _mapping(_last_cycle(generator).get("deploy_failures"))
        self._checked = _mapping(_mapping(check).get("results"))
        self._compared = reconciliation is not None
        self._views = _mapping(_mapping(reconciliation).get("views"))
        self._bar = bar_pct

    def judge(self, name: str, label: str | None, place: Placement) -> _Judged:
        def outcome(
            verdict: str, reason: str = "", share: float | None = None
        ) -> MeasureOutcome:
            return MeasureOutcome(
                name,
                label,
                verdict,
                share,
                _short(reason),
                stated_difference=place.stated_difference,
                difference_known=place.known,
                approximation=place.approximation,
            )

        deployed = _mapping(self._deployed.get(place.table))
        status = str(deployed.get("status") or "").lower()
        if status in _NOT_DEPLOYED_STATUSES:
            detail = deployed.get("message") or deployed.get("error") or status
            return _Judged(outcome(NOT_DEPLOYED, f"its view did not deploy: {detail}"))
        failure = str(self._failures.get(place.table) or "")
        if failure.startswith("error"):
            return _Judged(outcome(NOT_DEPLOYED, f"its view did not deploy: {failure}"))
        checked = _mapping(
            _mapping(_mapping(self._checked.get(place.table)).get("per_measure")).get(
                place.measure
            )
        )
        if str(checked.get("status") or "").lower() == "fail":
            detail = checked.get("error") or "the statement failed"
            return _Judged(
                outcome(CHECK_FAILED, f"the check could not run it: {detail}")
            )
        if not self._compared:
            return _Judged(outcome(NOT_COMPARED, "not compared with Power BI"))
        report, entry = _reconciled(
            self._views, _view_keys(self._generator, place.table), place.measure
        )
        share = _match_share(entry)
        if share is None:
            if entry.get("not_compared"):
                return _Judged(outcome(NOT_COMPARED, str(entry["not_compared"])))
            if entry.get("error"):
                reason = f"the comparison of this measure failed: {entry['error']}"
            elif place.measure in _items(report.get("timed_out_measures")):
                reason = "the Power BI query timed out"
            elif report.get("error"):
                reason = f"the comparison of its view failed: {report['error']}"
            else:
                reason = "the comparison holds no result for it"
            return _Judged(outcome(NOT_COMPARED, reason))
        total = int(_number(entry.get("cells_total")) or 0)
        aligned = int(_number(entry.get("cells_aligned")) or 0)
        if share >= self._bar:
            return _Judged(outcome(MATCHED, "", share), total, aligned)
        reason = str(entry.get("classification") or "below the bar")
        return _Judged(outcome(BELOW_BAR, reason, share), total, aligned)


def _worst(judged: list[_Judged]) -> _Judged:
    """One verdict for a measure that is in several views: a failing one wins."""
    failing = [j for j in judged if j.outcome.verdict in FAILING_VERDICTS]
    if failing:
        return min(
            failing,
            key=lambda j: (
                101.0 if j.outcome.match_share is None else j.outcome.match_share
            ),
        )
    matched = [j for j in judged if j.outcome.verdict == MATCHED]
    return (matched or judged)[0]


def _run_kind(live: bool, comparison: str) -> str:
    """``offline`` without a comparison; else what the views were compared with."""
    if not live:
        return OFFLINE
    return REFERENCE if comparison == COMPARED_WITH_REFERENCE else LIVE


def build_record(
    *,
    model: str,
    date: str,
    generator: Mapping[str, Any],
    kasal_commit: str | None = None,
    llm_endpoint: str | None = None,
    deploy: Mapping[str, Any] | None = None,
    check: Mapping[str, Any] | None = None,
    reconciliation: Mapping[str, Any] | None = None,
    comparison: str = COMPARED_WITH_POWER_BI,
    inventory: Mapping[str, Any] | None = None,
    run_time_seconds: float | None = None,
    bar_pct: float = DEFAULT_BAR_PCT,
) -> BenchmarkRecord:
    """The record of one model from the answers of its run.

    Args:
        model: The benchmark model's name.
        date: The day of the run, ``YYYY-MM-DD``.
        generator: The metric view generator's answer.
        kasal_commit: The commit that ran, when known.
        llm_endpoint: The endpoint that translated DAX, when one was used.
        deploy: The deployer's answer in mode ``deploy``, when the run deployed.
        check: The deployer's answer in mode ``check``, when the run checked.
        reconciliation: The comparison's answer (``views`` and ``overall``).
            Without it the run is ``offline`` and every comparison number is
            ``None``.
        comparison: What ``reconciliation`` compared the views with:
            ``COMPARED_WITH_POWER_BI`` or ``COMPARED_WITH_REFERENCE``.
        inventory: The model's ``inventory.json``; its ``measures`` give each
            measure its class.
        run_time_seconds: How long the run took, when known.
        bar_pct: Share of cells from which a measure counts as matching.

    Raises:
        BuildError: the generator's answer names no Power BI measure.
    """
    in_scope = measures_in_scope(generator)
    if not in_scope:
        raise BuildError(
            "the generator's answer holds no Power BI measure in `measures_with_dax`"
        )
    placements = placements_of(generator)
    reasons = _untranslated_reasons(generator)
    removed = _removed_on_deploy(generator)
    classes = _mapping(_mapping(inventory).get("measures"))
    judge = _Judge(generator, deploy, check, reconciliation, bar_pct)

    outcomes: list[MeasureOutcome] = []
    by_reason: Counter[str] = Counter()
    cells_compared = cells_matching = 0
    for name, given_name in in_scope:
        reason, generator_label = reasons.get(name, ("", ""))
        label = str(classes.get(name) or generator_label or "") or None
        places = placements.get(name) or placements.get(given_name) or []
        if not places and name in removed:
            outcomes.append(
                MeasureOutcome(name, label, NOT_DEPLOYED, None, removed[name][0])
            )
            continue
        if not places:
            reason = reason or _NO_REASON
            by_reason[reason] += 1
            outcomes.append(MeasureOutcome(name, label, NOT_TRANSLATED, None, reason))
            continue
        judged = _worst([judge.judge(name, label, place) for place in places])
        outcomes.append(judged.outcome)
        cells_compared += judged.cells_compared
        cells_matching += judged.cells_matching

    live = reconciliation is not None
    if live and comparison not in COMPARISONS:
        raise BuildError(f"comparison {comparison!r} is not one of {COMPARISONS}")
    verdicts = Counter(outcome.verdict for outcome in outcomes)
    untranslated = verdicts[NOT_TRANSLATED]
    return BenchmarkRecord(
        model=model,
        date=date,
        kasal_commit=kasal_commit,
        llm_endpoint=llm_endpoint,
        run_kind=_run_kind(live, comparison),
        measures_in_scope=len(outcomes),
        translated=len(outcomes) - untranslated,
        untranslated=untranslated,
        untranslated_by_reason=dict(sorted(by_reason.items())),
        compared=verdicts[MATCHED] + verdicts[BELOW_BAR] if live else None,
        cells_compared=cells_compared if live else None,
        cells_matching=cells_matching if live else None,
        measures_at_or_above_bar=verdicts[MATCHED] if live else None,
        run_time_seconds=run_time_seconds,
        bar_pct=bar_pct,
        measures=tuple(outcomes),
    )
