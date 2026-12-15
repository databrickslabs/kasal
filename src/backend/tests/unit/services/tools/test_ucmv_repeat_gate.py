"""The repeat-run gate's comparison (``tests/benchmark/llm_repeat``): made-up measure names, no
endpoint. The live run is opt-in and is not in the unit suite."""

from __future__ import annotations

from types import SimpleNamespace

# `tests.benchmark.llm_repeat` puts the pip package on the path, then names the verdicts.
from tests.benchmark.llm_repeat import (
    NOT_TRANSLATED,
    compare_translated,
    translated_names,
)

MATCHED = "matched"


def _outcome(name: str, verdict: str):
    return SimpleNamespace(name=name, verdict=verdict)


def test_the_same_translated_sets_pass():
    verdict = compare_translated("model_a", {"Alpha", "Beta"}, {"Beta", "Alpha"})
    assert verdict.same
    assert verdict.only_first == () and verdict.only_second == ()
    assert "same 2 translated measures" in verdict.line()


def test_a_measure_translated_in_one_run_only_fails_and_is_named_on_its_side():
    verdict = compare_translated("model_a", {"Alpha", "Gamma"}, {"Alpha", "Delta"})
    assert not verdict.same
    assert verdict.only_first == ("Gamma",)
    assert verdict.only_second == ("Delta",)
    line = verdict.line()
    assert line.startswith("model_a: DIFFERENT")
    assert "only in the first run: ['Gamma']" in line
    assert "only in the second run: ['Delta']" in line


def test_an_empty_set_against_a_set_is_a_difference():
    assert not compare_translated("model_a", set(), {"Alpha"}).same


def test_translated_names_counts_every_verdict_but_not_translated():
    measures = [
        _outcome("Alpha", MATCHED),
        _outcome("Beta", "not_compared"),
        _outcome("Gamma", NOT_TRANSLATED),
    ]
    assert translated_names(measures) == frozenset({"Alpha", "Beta"})
