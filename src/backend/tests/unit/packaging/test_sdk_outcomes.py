"""The numbers of the summary: each from a named field of a tool's answer.

The answers below have the shape the tools return: the UC Metric View
Generator's `stats` (one entry per table), the Metric View Deployer's
`summary` beside its `deployment_results`, and the reconciliation's
`overall` beside its `views`.
"""

import json
from pathlib import Path
from typing import Any

from kasal.sdk.outcomes import (
    METRIC_FIELDS,
    RunMetrics,
    RunOutcome,
    model_results,
    run_metrics,
)

GENERATOR = {
    "yaml": {"ucm_sales": "version: 1.1\n", "none_allocated_measures": "..."},
    "sql": {"ucm_sales": "CREATE VIEW ..."},
    "stats": {
        "Fact_Sales": {
            "total": 12,
            "translated": 9,
            "untranslatable": 3,
            "artifacts": 1,
        },
        "Fact_Stock": {"total": 4, "translated": 4, "untranslatable": 0},
        "Dim_Date": {"skipped": True, "reason": "no measures"},
        "__unassigned__": {"total": 2, "translated": 0, "untranslatable": 2},
    },
    "views_generated": 1,
}
DEPLOYER = {
    "deployment_results": {
        "ucm_sales": {"status": "deployed"},
        "ucm_stock": {"status": "deployed"},
        "ucm_todo": {"status": "skipped"},
    },
    "summary": {
        "total": 3,
        "validated": 0,
        "deployed": 2,
        "deployed_incomplete": 0,
        "deployed_grants_incomplete": 0,
        "skipped": 1,
        "errors": 0,
        "dry_run": False,
    },
}
RECONCILIATION = {
    "views": {"ucm_sales": {"summary": {"total_measures": 9}}},
    "overall": {
        "views": 1,
        "views_scored": 1,
        "measures_at_100": 7,
        "total_measures": 9,
        "measures_timed_out": 0,
        "cells_total": 200,
        "cells_aligned": 183,
        "overall_cell_pct": 91.5,
    },
}


def test_the_generators_stats_are_summed_over_its_tables() -> None:
    metrics = run_metrics({"content": json.dumps(GENERATOR)})

    assert metrics == RunMetrics(measures_translated=13, measures_untranslated=5)


def test_the_deployers_summary_says_how_many_views_were_deployed() -> None:
    assert run_metrics(DEPLOYER).metric_views_deployed == 2


def test_a_dry_run_deployed_nothing() -> None:
    dry = {
        "deployment_results": {"v": {"status": "validated"}},
        "summary": {"total": 1, "validated": 1, "deployed": 0, "dry_run": True},
    }

    assert run_metrics(dry).metric_views_deployed == 0


def test_the_reconciliation_says_what_was_compared_and_what_matched() -> None:
    metrics = run_metrics(json.dumps(RECONCILIATION))

    assert metrics.measures_compared == 9
    assert metrics.matching_share == 91.5


def test_a_flow_gets_every_number_from_the_trace_of_its_tool_calls() -> None:
    """A flow's result is its last crew's answer only."""
    metrics = run_metrics(
        {"status": "completed", "message": "flow done"},
        [GENERATOR, DEPLOYER, RECONCILIATION],
    )

    assert metrics.as_dict() == {
        "measures_translated": 13,
        "measures_untranslated": 5,
        "measures_approximated": None,
        "measures_compared": 9,
        "matching_share": 91.5,
        "metric_views_deployed": 2,
    }
    assert tuple(metrics.as_dict()) == METRIC_FIELDS


def test_a_number_the_run_did_not_report_is_none_never_a_guess() -> None:
    assert run_metrics(None) == RunMetrics()
    assert run_metrics("the agent wrote prose about 12 measures") == RunMetrics()
    assert run_metrics({"proposed_config": {"a": 1}, "summary": {"deployed": 4}}) == (
        RunMetrics()
    ), "a `summary` that is not the deployer's is not read"
    # Views were written, but the answer states no counts: not counted from the views.
    assert run_metrics({"yaml": {"a": "x", "b": "y"}, "sql": {}}) == RunMetrics()
    # No cell was compared: the tool's own percentage is 0.0, the share is unknown.
    none_compared = {
        "views": {},
        "overall": {"total_measures": 0, "cells_total": 0, "cells_aligned": 0},
    }
    assert run_metrics(none_compared).matching_share is None
    assert run_metrics(none_compared).measures_compared == 0


def test_a_value_that_is_not_a_count_is_not_used() -> None:
    odd = {
        "yaml": {},
        "sql": {},
        "stats": {
            "a": {"translated": "9", "untranslatable": True},
            "b": {"translated": -1, "untranslatable": 2.5},
            "c": "not a table entry",
        },
    }
    more_aligned_than_compared = {
        "views": {},
        "overall": {"cells_total": 10, "cells_aligned": 11, "total_measures": None},
    }

    assert run_metrics(odd) == RunMetrics()
    assert run_metrics(more_aligned_than_compared) == RunMetrics()


def outcome(
    name: str, model: str, status: str = "COMPLETED", **more: Any
) -> RunOutcome:
    error = None if status == "COMPLETED" else "boom"
    return RunOutcome(
        name, f"exec-{name}-{model}", status, error, (), model=model, **more
    )


def test_a_models_result_gathers_its_runs() -> None:
    outcomes = [
        outcome(
            "generate", "a", seconds=10.0, metrics=RunMetrics(measures_translated=5)
        ),
        outcome(
            "deploy",
            "a",
            seconds=2.5,
            metrics=RunMetrics(measures_translated=99, metric_views_deployed=2),
        ),
        outcome("generate", "b", "FAILED", seconds=1.0),
    ]

    first, second, third = model_results(
        outcomes, ["generate", "deploy"], ["a", "b", "c"]
    )

    assert (first.ok, first.status, first.error, first.seconds) == (
        True,
        "COMPLETED",
        None,
        12.5,
    )
    # Each number from the first run that reports it.
    assert first.metrics == RunMetrics(measures_translated=5, metric_views_deployed=2)
    assert (second.ok, second.status, second.error) == (
        False,
        "FAILED",
        "generate: boom",
    )
    assert (third.ok, third.status, third.seconds) == (False, "NOT_STARTED", None)
    assert third.runs == ()
    data = first.as_dict()
    assert data["model"] == "a" and data["measures_translated"] == 5
    assert [run["name"] for run in data["runs"]] == ["generate", "deploy"]
    assert json.dumps(data)


def test_a_plain_outcome_is_printed_as_it_always_was() -> None:
    plain = RunOutcome("config", "exec-1", "FAILED", "boom", (Path("/tmp/x"),))

    assert plain.as_dict() == {
        "name": "config",
        "execution_id": "exec-1",
        "status": "FAILED",
        "ok": False,
        "error": "boom",
        "files": ["/tmp/x"],
    }
    assert outcome("config", "a", seconds=1.0).as_dict()["metrics"] == (
        RunMetrics().as_dict()
    )
