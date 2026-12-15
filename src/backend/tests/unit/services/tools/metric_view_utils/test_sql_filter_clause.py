"""A FILTER (WHERE ...) clause on a non-aggregate is moved onto its one aggregate, or refused.

Unity Catalog refuses ``NULLIF(SUM(x), 0) FILTER (WHERE c)`` for the whole view; the deploy then
removed the measure by bisection. Made-up columns throughout.
"""

from __future__ import annotations

import pytest

from src.services.tools.metric_view_utils.sql_filter_clause import (
    misplaced_filter,
    move_into_aggregate,
)
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    rejection_reason,
    sanitize_measure_sql,
)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "NULLIF(SUM(source.qty), 0) FILTER (WHERE source.kind = 'A')",
            "NULLIF(SUM(source.qty) FILTER (WHERE source.kind = 'A'), 0)",
        ),
        (
            "COALESCE(NULLIF(COUNT(DISTINCT source.id), 0), 0) FILTER(WHERE source.ok)",
            "COALESCE(NULLIF(COUNT(DISTINCT source.id) FILTER(WHERE source.ok), 0), 0)",
        ),
        (
            "SUM(source.a) FILTER (WHERE source.b > 1) / "
            "NULLIF(NULLIF(SUM(source.c), 0) FILTER (WHERE source.b > 1), 0)",
            "SUM(source.a) FILTER (WHERE source.b > 1) / "
            "NULLIF(NULLIF(SUM(source.c) FILTER (WHERE source.b > 1), 0), 0)",
        ),
    ],
)
def test_the_clause_goes_on_the_one_aggregate(sql, expected):
    assert move_into_aggregate(sql) == expected
    assert misplaced_filter(expected) is None


def test_a_filter_on_an_aggregate_is_left_alone():
    sql = "SUM(source.qty) FILTER (WHERE source.kind IN ('A', 'B'))"
    assert move_into_aggregate(sql) == sql
    assert misplaced_filter(sql) is None


def test_a_literal_is_not_read_as_sql():
    sql = "SUM(source.qty) FILTER (WHERE source.note = 'x) FILTER (WHERE y')"
    assert move_into_aggregate(sql) == sql
    assert misplaced_filter(sql) is None


@pytest.mark.parametrize(
    "sql",
    [
        # Two aggregates: which one the clause filters is not one meaning.
        "(SUM(source.a) - SUM(source.b)) FILTER (WHERE source.c = 1)",
        # The aggregate already has a FILTER of its own.
        "NULLIF(SUM(source.a) FILTER (WHERE source.d), 0) FILTER (WHERE source.c = 1)",
        # No aggregate at all.
        "ROUND(source.a, 2) FILTER (WHERE source.c = 1)",
        "CASE WHEN source.a > 0 THEN 1 END FILTER (WHERE source.c = 1)",
    ],
)
def test_anything_else_is_refused(sql):
    assert move_into_aggregate(sql) == sql
    assert misplaced_filter(sql)


def test_the_sanitizer_rewrites_and_the_guard_refuses_what_is_left():
    sql, _ = sanitize_measure_sql(
        "NULLIF(SUM(source.qty), 0) FILTER (WHERE source.kind = 'A')", is_base=False
    )
    assert sql is not None and "SUM(source.qty) FILTER (WHERE" in sql
    assert rejection_reason("SUM(T[qty])", sql) is None
    reason = rejection_reason(
        "SUM(T[a]) - SUM(T[b])",
        "(SUM(source.a) - SUM(source.b)) FILTER (WHERE source.c = 1)",
    )
    assert reason and "not an aggregate function" in reason
