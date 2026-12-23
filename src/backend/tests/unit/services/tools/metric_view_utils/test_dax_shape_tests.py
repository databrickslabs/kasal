"""The shape test of an LLM answer (``dax_llm_shape_tests``) and its DAX evaluator
(``dax_shape_eval``): made-up measures over a made-up fact ``Orders``."""

from __future__ import annotations

import sqlite3
import time

import pytest

from src.services.tools.metric_view_utils import dax_shape_eval as ev
from src.services.tools.metric_view_utils.dax_llm_shape_tests import (
    _GROUP,
    _run_sql,
    shape_test,
)

_VIEW_DAX = {"EU Amount": 'CALCULATE(SUM(Orders[amount]), Orders[region] = "EU")'}


def _status(dax: str, sql: str, **kw) -> str:
    return shape_test(dax, sql, fact="Orders", measure_dax=_VIEW_DAX, **kw).status


@pytest.mark.parametrize(
    "dax, sql",
    [
        ("SUM(Orders[amount])", "SUM(source.amount)"),
        (
            'CALCULATE(SUM(Orders[amount]), Orders[region] = "EU")',
            "SUM(source.amount) FILTER (WHERE source.region = 'EU')",
        ),
        (
            'CALCULATE(SUM(Orders[amount]), Orders[region] <> "EU")',
            "SUM(source.amount) FILTER (WHERE source.region IS NULL OR source.region <> 'EU')",
        ),
        (
            "DIVIDE(SUM(Orders[a]), SUM(Orders[b]))",
            "SUM(source.a) / NULLIF(SUM(source.b), 0)",
        ),
        (
            'CALCULATE(SUM(Orders[a]), Orders[r] IN {"X", "Y"})',
            "SUM(source.a) FILTER (WHERE source.r IN ('X', 'Y'))",
        ),
        (
            "COUNTROWS(FILTER(Orders, Orders[q] > 5))",
            "COUNT(*) FILTER (WHERE source.q > 5)",
        ),
        # BLANK + x is x in DAX; the sanitizer's rewrite of the sum makes the SQL agree.
        (
            'CALCULATE(SUM(Orders[a]), Orders[r] = "X") + CALCULATE(SUM(Orders[a]), Orders[r] = "Y")',
            "SUM(source.a) FILTER (WHERE source.r = 'X') + SUM(source.a) FILTER (WHERE source.r = 'Y')",
        ),
        ("SUMX(Orders, Orders[q] * Orders[p])", "SUM(source.q * source.p)"),
        ("[EU Amount] * 2", "MEASURE(eu_amount) * 2"),
    ],
)
def test_a_faithful_answer_passes(dax, sql):
    assert (
        _status(
            dax,
            sql,
            measure_sql={
                "eu_amount": "SUM(source.amount) FILTER (WHERE source.region = 'EU')"
            },
        )
        == "passed"
    )


@pytest.mark.parametrize(
    "dax, sql, why",
    [
        # <> drops the BLANK rows in SQL, keeps them in DAX.
        (
            'CALCULATE(SUM(Orders[amount]), Orders[region] <> "EU")',
            "SUM(source.amount) FILTER (WHERE source.region <> 'EU')",
            "blank rows",
        ),
        # A filter the DAX does not have (the borrowed-filter defect).
        (
            "CALCULATE(SUMX(Orders, Orders[q]))",
            "SUM(source.q) FILTER (WHERE source.kind IN ('P', 'Q'))",
            "extra filter",
        ),
        (
            "DIVIDE(SUM(Orders[a]), SUM(Orders[b]))",
            "SUM(source.b) / NULLIF(SUM(source.a), 0)",
            "ratio",
        ),
        # DISTINCTCOUNT counts the BLANK.
        ("DISTINCTCOUNT(Orders[c])", "COUNT(DISTINCT source.c)", "blank value"),
        # The referenced measure's filter replaces the outer one: the EU amount, not nothing.
        (
            'CALCULATE([EU Amount], Orders[region] = "US")',
            "SUM(source.amount) FILTER (WHERE source.region = 'EU' AND source.region = 'US')",
            "replacement",
        ),
    ],
)
def test_a_wrong_answer_fails_with_the_cell(dax, sql, why):
    outcome = shape_test(dax, sql, fact="Orders", measure_dax=_VIEW_DAX)
    assert outcome.failed, why
    assert "the DAX gives" in outcome.detail
    assert "group | " in outcome.case  # the table, for the retry


@pytest.mark.parametrize(
    "dax, sql",
    [
        ("CALCULATE(SUM(Orders[amount]), ALL(Orders[region]))", "SUM(source.amount)"),
        ("SUM(Customers[credit])", "SUM(c.credit)"),
        (
            "SUM(Orders[amount])",
            "SUM(source.amount) - LAG(SUM(source.amount)) OVER (ORDER BY source.month)",
        ),
        ("VAR x = SUM(Orders[a]) RETURN x", "SUM(source.a)"),
        ("SUM(Orders[amount])", "SUM(d.amount)"),
        ("[Unknown Measure]", "MEASURE(unknown_measure)"),
    ],
)
def test_what_cannot_be_computed_exactly_is_skipped(dax, sql):
    assert _status(dax, sql) == "skipped"


def test_a_windowed_measure_is_skipped():
    assert (
        _status("SUM(Orders[amount])", "SUM(source.amount)", windowed=True) == "skipped"
    )


def test_dax_columns_match_the_fact_columns_by_letters():
    outcome = shape_test(
        'CALCULATE(SUM(Orders[Sales Amount]), Orders[Sales Region] = "EU")',
        "SUM(source.sales_amount) FILTER (WHERE source.sales_region = 'EU')",
        fact="Orders",
        fact_columns=("sales_amount", "sales_region"),
    )
    assert outcome.status == "passed"


def test_the_evaluator_reads_blank_as_dax_does():
    rows = [{"a": None, "r": "X"}, {"a": 5.0, "r": None}]
    evaluator = ev.Evaluator("T", rows, {}, lambda c: c)
    # BLANK + 5 = 5; BLANK * 5 = BLANK; BLANK <> "X" is TRUE.
    assert evaluator.value(ev.parse('CALCULATE(SUM(T[a]), T[r] = "X") + 5'), []) == 5.0
    assert evaluator.value(ev.parse('CALCULATE(SUM(T[a]), T[r] = "X") * 5'), []) is None
    assert evaluator.value(ev.parse('CALCULATE(SUM(T[a]), T[r] <> "X")'), []) == 5.0
    assert evaluator.value(ev.parse("DIVIDE(SUM(T[a]), 0, 7)"), []) == 7.0
    with pytest.raises(ev.Unsupported):
        evaluator.value(ev.parse("SUM(T[a]) / 0"), [])


# The SQL under test is an LLM's answer: it may only read the 12-row table, within a
# step budget. A refusal raises sqlite3.Error, which shape_test reports as skipped.
_SANDBOX_ROWS = [{_GROUP: "g1", "a": 1.0}, {_GROUP: "g2", "a": 2.0}]


def test_the_sql_under_test_still_runs_in_the_sandbox():
    assert _run_sql("SUM(source.a)", _SANDBOX_ROWS, {"a"}) == {
        None: 3.0,
        "g1": 1.0,
        "g2": 2.0,
    }


def test_the_sql_under_test_may_not_read_another_table():
    with pytest.raises(sqlite3.Error):
        _run_sql("(SELECT COUNT(*) FROM sqlite_master)", _SANDBOX_ROWS, {"a"})


def test_a_recursive_cte_in_the_sql_under_test_is_refused():
    endless = "(WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT MAX(x) FROM c)"
    with pytest.raises(sqlite3.Error):
        _run_sql(endless, _SANDBOX_ROWS, {"a"})


def test_sql_over_the_step_budget_is_interrupted_quickly():
    # 12^6 rows if it ran to the end; the budget stops it within a fraction of a second.
    rows = [{_GROUP: f"g{i % 3}", "a": float(i)} for i in range(12)]
    heavy = (
        "(SELECT COUNT(*) FROM shape a, shape b, shape c, shape d, shape e, shape f)"
    )
    started = time.monotonic()
    with pytest.raises(sqlite3.OperationalError, match="interrupted"):
        _run_sql(heavy, rows, {"a"})
    assert time.monotonic() - started < 5
