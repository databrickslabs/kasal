"""A view the deployer skipped is not a view the warehouse refused.

The deployer skips a view with no measure (an empty YAML) or with a TODO source without
sending it. Those used to be counted as refused by the warehouse, so the run's warning said
so about views that were never sent. They are reported apart now.
"""

from __future__ import annotations

from src.services.tools.metric_view_utils.reconciliation.loop import (
    LoopResult,
    not_sent_views,
    refused_views,
)
from src.services.tools.ucmv_iterative_recon import refused_output
from src.services.tools.ucmv_recon_warnings import not_sent_problems, refused_problems

EMPTY = "skipped: no metric view: empty YAML (a table without measures)"
TODO = "skipped: no metric view: the source is still a TODO placeholder"
ERROR = "error: [PARSE_ERROR] bad column"


def _result() -> LoopResult:
    return LoopResult(
        final_yaml={
            "empty_view": "",
            "todo_view": "source: TODO.x\n",
            "bad_view": "v: 1\n",
            "good_view": "v: 2\n",
        },
        final_failures={"empty_view": EMPTY, "todo_view": TODO, "bad_view": ERROR},
        stop_reason="converged",
    )


def test_skipped_views_are_not_refused_and_the_rest_are() -> None:
    result = _result()
    assert refused_views(result) == {"bad_view": ERROR}
    assert not_sent_views(result) == {"empty_view": EMPTY, "todo_view": TODO}


def test_the_answer_keeps_the_two_apart() -> None:
    out = refused_output(_result())
    assert set(out["yaml"]) == {"good_view"}
    assert set(out["deploy_refused"]) == {"bad_view"}
    assert out["deploy_not_sent"]["empty_view"]["reason"] == EMPTY


def test_the_warnings_count_what_the_warehouse_refused_only() -> None:
    out = refused_output(_result())
    refused = refused_problems(out["deploy_refused"])
    not_sent = not_sent_problems(out["deploy_not_sent"])
    assert refused == [
        "deploy: 1 metric view(s) refused by the warehouse and not healed (bad_view); "
        "they are left out of the definitions, each error is in deploy_refused"
    ]
    assert not_sent and "2 metric view(s) not sent to the warehouse" in not_sent[0]
    assert "refused by the warehouse" not in not_sent[0]


def test_no_warning_when_nothing_was_skipped() -> None:
    result = LoopResult(
        final_yaml={"v": "v: 1\n"}, final_failures={}, stop_reason="converged"
    )
    assert refused_output(result) == {"yaml": {"v": "v: 1\n"}}
    assert refused_problems({}) == [] and not_sent_problems({}) == []
