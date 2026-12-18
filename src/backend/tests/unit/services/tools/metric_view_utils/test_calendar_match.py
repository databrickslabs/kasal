"""Time-intelligence windows count only the fact rows the calendar matches (``calendar_match.py``),
on small made-up views."""

from src.services.tools.metric_view_utils.calendar_match import (
    UNMATCHED_DIFFERENCE,
    limit_to_matched_rows,
    match_expression,
    without_limit,
)
from src.services.tools.metric_view_utils.calendar_rows import fact_rows_only
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)

CAL_JOIN = {"name": "cal", "source": "main.s.cal", "on": "source.sold_on = cal.day"}
PERIOD_KEY = {"name": "period_key", "expr": "TRY_CAST(cal.period AS INT)"}
FACT_KEY = {"name": "period_key", "expr": "TRY_CAST(source.period AS INT)"}
PY = {
    "order": "period_key",
    "range": "current",
    "offset": -1000,
    "semiadditive": "last",
}


def _measure(name: str, sql: str, window=None) -> TranslationResult:
    return TranslationResult(
        measure_name=name,
        original_name=name.title(),
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category="rule",
        window_spec=window,
    )


def _spec(measures, dimension=PERIOD_KEY) -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="main.s.sales",
        view_name="sales",
        comment="",
        joins=[dict(CAL_JOIN)],
        dimensions=[dict(dimension)],
        measures=measures,
        untranslatable=[],
    )


def test_the_calendar_date_is_the_match_when_known():
    spec = _spec([])
    assert match_expression(spec, "cal.day", PY) == "cal.day"


def test_an_order_on_the_calendar_join_is_the_match():
    assert match_expression(_spec([]), "", PY) == "cal.period"


def test_an_order_on_a_fact_column_is_no_match():
    assert match_expression(_spec([], FACT_KEY), "", PY) == ""


def test_each_aggregate_is_limited_to_the_matched_rows():
    py = _measure(
        "net_py", "SUM(source.amount) - SUM(source.cost) FILTER (WHERE x = 1)", PY
    )
    spec = _spec([py])
    assert limit_to_matched_rows(spec, py, "cal.day")
    assert py.sql_expr == (
        "SUM(source.amount) FILTER (WHERE cal.day IS NOT NULL) - "
        "SUM(source.cost) FILTER (WHERE (x = 1) AND (cal.day IS NOT NULL))"
    )
    assert not py.stated_difference


def test_a_measure_read_through_measure_is_written_out_and_limited():
    base = _measure("amount", "SUM(source.amount)")
    rows = _measure("rows", "COUNT(*)")
    py = _measure("amount_py", "MEASURE(amount) / MEASURE(`rows`)", PY)
    spec = _spec([base, rows, py])
    assert limit_to_matched_rows(spec, py, "cal.day")
    assert py.sql_expr == (
        "(SUM(source.amount) FILTER (WHERE cal.day IS NOT NULL)) / "
        "(NULLIF(COUNT(*) FILTER (WHERE cal.day IS NOT NULL), 0))"
    )
    # The measures it reads are unchanged.
    assert base.sql_expr == "SUM(source.amount)" and rows.sql_expr == "COUNT(*)"


def test_a_measure_reading_a_window_states_the_difference_instead():
    other = _measure("other_py", "SUM(source.amount)", PY)
    py = _measure("both_py", "MEASURE(other_py) + SUM(source.cost)", PY)
    spec = _spec([other, py])
    assert not limit_to_matched_rows(spec, py, "cal.day")
    assert py.sql_expr == "MEASURE(other_py) + SUM(source.cost)"
    assert py.stated_difference.startswith(
        "prior year: correct only when grouped by period_key"
    )
    assert py.stated_difference.endswith(UNMATCHED_DIFFERENCE)


def test_a_sql_window_function_states_the_difference_instead():
    py = _measure("ranked_py", "SUM(source.amount) OVER (PARTITION BY 1)", PY)
    assert not limit_to_matched_rows(_spec([py]), py, "cal.day")
    assert UNMATCHED_DIFFERENCE in py.stated_difference


def test_an_order_on_a_fact_column_leaves_the_measure_as_it_is():
    py = _measure("amount_py", "SUM(source.amount)", PY)
    assert not limit_to_matched_rows(_spec([py], FACT_KEY), py, "")
    assert py.sql_expr == "SUM(source.amount)" and not py.stated_difference


def test_a_filtered_measure_reference_is_written_out_with_its_filter_inside():
    """``MEASURE(m) FILTER (WHERE c)`` written out as ``(m) FILTER (WHERE c)`` is a FILTER on a
    parenthesis, which Unity Catalog refuses (PARSE_SYNTAX_ERROR: ``ai_actual_py`` of the
    e2e run). The clause goes onto each aggregate of ``m`` instead."""
    from src.services.tools.metric_view_utils.sql_filter_clause import (
        misplaced_filter,
    )

    total = _measure("total", "SUM(source.kbi_value) FILTER (WHERE source.f = 'A')")
    py = _measure(
        "ai_py",
        "MEASURE(total) FILTER (WHERE source.kbi = 'K5') "
        "- MEASURE(total) FILTER (WHERE source.kbi = 'K6')",
        PY,
    )
    spec = _spec([total, py])
    assert limit_to_matched_rows(spec, py, "cal.day")
    assert misplaced_filter(py.sql_expr) is None, py.sql_expr
    assert ") FILTER" not in py.sql_expr.replace(") FILTER (WHERE (", "")
    assert py.sql_expr == (
        "(SUM(source.kbi_value) FILTER (WHERE ((source.f = 'A') AND (source.kbi = 'K5')) "
        "AND (cal.day IS NOT NULL))) - "
        "(SUM(source.kbi_value) FILTER (WHERE ((source.f = 'A') AND (source.kbi = 'K6')) "
        "AND (cal.day IS NOT NULL)))"
    )


def test_a_filtered_reference_to_several_aggregates_filters_each_of_them():
    ratio = _measure("ratio", "SUM(source.a) / NULLIF(SUM(source.b), 0)")
    py = _measure("ratio_py", "MEASURE(ratio) FILTER (WHERE source.k = 1)", PY)
    assert limit_to_matched_rows(_spec([ratio, py]), py, "cal.day")
    assert py.sql_expr == (
        "(SUM(source.a) FILTER (WHERE (source.k = 1) AND (cal.day IS NOT NULL)) / "
        "NULLIF(SUM(source.b) FILTER (WHERE (source.k = 1) AND (cal.day IS NOT NULL)), 0))"
    )


def test_the_limit_is_taken_out_again_in_every_form_it_is_written():
    plain, kept = "SUM(source.amount)", "SUM(source.cost) FILTER (WHERE x = 1)"
    for sql in (plain, kept, f"COUNT(*) + {kept}"):
        limited = fact_rows_only(sql, "cal.day IS NOT NULL")
        with_fact_rows = fact_rows_only(limited)  # calendar_rows, afterwards
        assert "cal." not in without_limit(limited, {"cal"})
        undone = without_limit(with_fact_rows, {"cal"})
        assert "cal." not in undone and "_kasal_fact_row = 1" in undone
    assert without_limit(fact_rows_only(kept, "cal.day IS NOT NULL"), {"cal"}) == (
        "SUM(source.cost) FILTER (WHERE (x = 1))"
    )
    # Another join's limit stays.
    assert "cal.day" in without_limit(
        fact_rows_only(plain, "cal.day IS NOT NULL"), {"shop"}
    )
