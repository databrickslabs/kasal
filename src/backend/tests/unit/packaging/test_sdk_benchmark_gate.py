"""The regression gate over benchmark results, with fake results."""

from __future__ import annotations

from dataclasses import replace

import pytest

from kasal.sdk.benchmark import BenchmarkRecord, MeasureOutcome, compare, compare_runs
from kasal.sdk.benchmark.gate import class_changes


def record(*measures: MeasureOutcome, model: str = "demo", live: bool = True, **over):
    """A consistent record from its measures."""
    compared = [m for m in measures if m.verdict in ("matched", "below_bar")]
    untranslated = sum(m.verdict == "not_translated" for m in measures)
    base = BenchmarkRecord(
        model=model,
        date="2026-12-07",
        kasal_commit="abc",
        llm_endpoint=None,
        run_kind="live" if live else "offline",
        measures_in_scope=len(measures),
        translated=len(measures) - untranslated,
        untranslated=untranslated,
        untranslated_by_reason={},
        compared=len(compared) if live else None,
        cells_compared=10 * len(compared) if live else None,
        cells_matching=None,
        measures_at_or_above_bar=(
            sum(m.verdict == "matched" for m in measures) if live else None
        ),
        run_time_seconds=None,
        measures=tuple(measures),
    )
    return replace(base, **over)


def matched(name: str) -> MeasureOutcome:
    return MeasureOutcome(name, "aggregate", "matched", 100.0)


def below(name: str, share: float = 40.0) -> MeasureOutcome:
    return MeasureOutcome(name, "aggregate", "below_bar", share, "values differ")


def untranslated(name: str, reason: str = "No matching pattern") -> MeasureOutcome:
    return MeasureOutcome(name, "calculate_filter", "not_translated", None, reason)


def in_view(name: str) -> MeasureOutcome:
    return MeasureOutcome(name, "aggregate", "not_compared", None, "not compared")


def rules(regressions) -> list[str]:
    return [regression.rule for regression in regressions]


PREVIOUS = record(*(matched(f"m{i}") for i in range(9)), untranslated("u1"))


class TestGatePasses:
    def test_the_same_result_passes(self):
        assert compare(PREVIOUS, PREVIOUS) == []

    def test_a_better_result_passes(self):
        better = record(*(matched(f"m{i}") for i in range(9)), matched("u1"))
        assert compare(better, PREVIOUS) == []

    def test_a_fall_within_the_margin_passes(self):
        previous = record(*(matched(f"m{i}") for i in range(100)))
        new = record(
            *(matched(f"m{i}") for i in range(98)),
            in_view("m98"),
            in_view("m99"),
        )
        found = compare(new, previous, margin_points=2.0)
        assert "share_at_bar_fell" not in rules(found)


class TestGateFails:
    def test_a_deliberately_broken_translation_fails_the_gate(self):
        """The plan's check: break one translation, the gate must fail."""
        broken = record(
            *(matched(f"m{i}") for i in range(8)),
            untranslated("m8", "TODO: not emitted (untranslated DAX)"),
            untranslated("u1"),
        )
        found = compare(broken, PREVIOUS)
        assert rules(found) == [
            "untranslated_rose",
            "measure_lost",
            "share_at_bar_fell",
        ]
        assert found[0].message == (
            "demo: untranslated measures rose from 1 to 2 (newly untranslated: m8)"
        )
        assert found[1].measure == "m8"
        assert found[1].message == (
            "demo: the measure 'm8' was in a metric view and is not translated now: "
            "TODO: not emitted (untranslated DAX)"
        )
        assert found[2].message == (
            "demo: the share of measures at or above the 90 % bar fell from 90 % "
            "to 80 % (10.0 points; the margin is 2)"
        )

    def test_a_translation_that_now_gives_wrong_numbers_fails(self):
        wrong = record(
            *(matched(f"m{i}") for i in range(8)), below("m8"), untranslated("u1")
        )
        found = compare(wrong, PREVIOUS)
        assert rules(found) == ["share_at_bar_fell", "measure_regressed"]
        assert found[1].message == (
            "demo: the measure 'm8' matched Power BI and is now below_bar at 40 %: "
            "values differ"
        )

    def test_one_matched_measure_failing_is_enough_whatever_the_share(self):
        previous = record(*(matched(f"m{i}") for i in range(100)))
        new = record(*(matched(f"m{i}") for i in range(99)), below("m99", 89.9))
        found = compare(new, previous, margin_points=2.0)
        assert rules(found) == ["measure_regressed"]

    def test_a_new_measure_in_scope_that_is_untranslated_fails(self):
        grown = record(*PREVIOUS.measures, untranslated("u2"))
        found = compare(grown, PREVIOUS, margin_points=50.0)
        assert rules(found) == ["untranslated_rose"]

    def test_a_matched_measure_that_is_no_longer_compared_fails(self):
        new = record(
            *(matched(f"m{i}") for i in range(8)), in_view("m8"), untranslated("u1")
        )
        found = compare(new, PREVIOUS, margin_points=50.0)
        assert rules(found) == ["measure_regressed"]
        assert "is now not_compared" in found[0].message

    def test_a_measure_missing_from_the_new_result_fails(self):
        new = record(*(matched(f"m{i}") for i in range(8)), untranslated("u1"))
        found = compare(new, PREVIOUS, margin_points=50.0)
        assert rules(found) == ["measure_lost"]
        assert "not in the new result at all" in found[0].message

    def test_the_untranslated_count_rising_fails_also_offline(self):
        previous = record(in_view("a"), in_view("b"), live=False)
        new = record(in_view("a"), untranslated("b"), live=False)
        assert rules(compare(new, previous)) == ["untranslated_rose", "measure_lost"]

    def test_a_swap_keeps_the_count_and_still_fails(self):
        previous = record(in_view("a"), untranslated("b"), live=False)
        new = record(untranslated("a"), in_view("b"), live=False)
        assert rules(compare(new, previous)) == ["measure_lost"]

    def test_the_margin_is_configurable(self):
        previous = record(*(matched(f"m{i}") for i in range(10)))
        new = record(*(matched(f"m{i}") for i in range(9)), in_view("m9"))
        assert "share_at_bar_fell" in rules(compare(new, previous, margin_points=2))
        assert "share_at_bar_fell" not in rules(
            compare(new, previous, margin_points=10)
        )

    def test_many_new_untranslated_measures_are_summed_up(self):
        previous = record(*(in_view(f"m{i}") for i in range(14)), live=False)
        new = record(*(untranslated(f"m{i}") for i in range(14)), live=False)
        message = compare(new, previous)[0].message
        assert message.endswith("m9 and 4 more)")


class TestNotComparable:
    def test_an_offline_result_cannot_stand_in_for_a_reconciled_one(self):
        offline = record(*(in_view(f"m{i}") for i in range(9)), untranslated("u1"))
        offline = replace(
            offline, run_kind="offline", compared=None, measures_at_or_above_bar=None
        )
        found = compare(offline, PREVIOUS)
        assert rules(found) == ["not_comparable"]
        assert "the new one was not" in found[0].message

    def test_two_offline_results_are_compared_on_translation_only(self):
        offline = record(in_view("a"), untranslated("b"), live=False)
        assert compare(offline, offline) == []

    def test_a_reconciled_result_after_an_offline_one_passes(self):
        previous = record(in_view("a"), untranslated("b"), live=False)
        new = record(below("a"), untranslated("b"))
        assert compare(new, previous) == []

    def test_a_changed_bar_is_named(self):
        new = replace(PREVIOUS, bar_pct=80.0)
        found = compare(new, PREVIOUS)
        assert rules(found) == ["not_comparable"]
        assert "the bar changed from 90 % to 80 %" in found[0].message

    def test_two_different_models_are_refused(self):
        with pytest.raises(ValueError, match="cannot compare"):
            compare(record(model="a"), record(model="b"))


class TestCompareRuns:
    def test_every_model_is_judged(self):
        previous = {
            "a": record(matched("x"), model="a"),
            "b": record(matched("y"), model="b"),
        }
        new = {"a": record(matched("x"), model="a"), "b": record(below("y"), model="b")}
        result = compare_runs(new, previous)
        assert not result.passed
        assert {regression.model for regression in result.regressions} == {"b"}

    def test_a_model_without_a_new_result_fails(self):
        result = compare_runs({}, {"a": record(matched("x"), model="a")})
        assert rules(result.regressions) == ["model_missing"]

    def test_a_new_model_is_noted_and_does_not_fail(self):
        result = compare_runs({"a": record(matched("x"), model="a")}, {})
        assert result.passed
        assert result.notes == ("a: no previous result, nothing to compare with",)


def classed(name: str, klass: str, verdict: str = "matched") -> MeasureOutcome:
    share = 100.0 if verdict == "matched" else None
    return MeasureOutcome(name, klass, verdict, share, "")


class TestClassChanges:
    def test_a_class_change_is_noted_and_does_not_fail_the_gate(self):
        previous = record(classed("Label", "display", "not_compared"), matched("x"))
        new = record(classed("Label", "aggregate", "not_compared"), matched("x"))
        result = compare_runs({"demo": new}, {"demo": previous})
        assert result.passed
        assert len(result.notes) == 1
        assert "'Label' changed class from display to aggregate" in result.notes[0]
        assert "it enters the business scope" in result.notes[0]

    def test_a_measure_that_leaves_the_business_scope_is_said_so(self):
        previous = record(classed("Slicer", "aggregate", "not_compared"), matched("x"))
        new = record(classed("Slicer", "selected_value", "not_compared"), matched("x"))
        notes = class_changes(new, previous)
        assert notes == [
            "demo: the measure 'Slicer' changed class from aggregate to "
            "selected_value; it leaves the business scope"
        ]

    def test_a_class_change_inside_the_business_scope_says_it_stays(self):
        previous = record(classed("Rev", "aggregate"), matched("x"))
        new = record(classed("Rev", "iterator"), matched("x"))
        assert class_changes(new, previous)[0].endswith(
            "it stays in the business scope"
        )

    def test_an_unchanged_class_is_not_noted(self):
        previous = record(classed("Rev", "aggregate"))
        assert class_changes(record(classed("Rev", "aggregate")), previous) == []

    def test_a_new_or_dropped_measure_is_not_a_class_change(self):
        previous = record(classed("Old", "aggregate"))
        new = record(classed("New", "display"))
        assert class_changes(new, previous) == []

    def test_a_model_is_compared_only_with_its_own_result(self):
        with pytest.raises(ValueError):
            class_changes(record(model="a"), record(model="b"))
