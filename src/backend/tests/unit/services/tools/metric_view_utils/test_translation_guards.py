"""The one verdict every translation path asks for (``sql_measure_sanitizer.rejection_reason``)
and the checks added to it: DAX functions left in the SQL, a period function the SQL drops,
filter-context removal the SQL drops."""

from __future__ import annotations

import pytest

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    detect_lost_dax_component,
    detect_silent_wrong,
    not_emitted_reason,
    rejected_because,
    rejection_reason,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml


@pytest.mark.parametrize(
    "sql",
    [
        "TOTALYTD(MEASURE(sales_amount), source.date)",
        "SUM(source.x) FILTER (WHERE source.d IN (DATESINPERIOD(source.d, 1, -3, MONTH)))",
        "MEASURE(a) / NULLIF(REMOVEFILTERS(product), 0)",
        "previousmonth (source.d)",
        "SELECTEDVALUE(source.metric)",
    ],
)
def test_a_dax_function_in_the_sql_is_rejected(sql):
    assert detect_silent_wrong(sql) == "untranslated DAX function"


@pytest.mark.parametrize(
    "sql",
    [
        "SUM(source.total_ytd)",
        "SUM(source.x) FILTER (WHERE source.previous_month = 1)",
        "MEASURE(sales_all_selected)",
    ],
)
def test_a_column_with_a_similar_name_is_not_a_dax_function(sql):
    assert detect_silent_wrong(sql) is None


@pytest.mark.parametrize(
    "dax",
    [
        "TOTALYTD([Sales], Calendar[date])",
        "CALCULATE([Sales], PREVIOUSMONTH(Calendar[date]))",
        "CALCULATE([Sales], DATESINPERIOD(Calendar[date], MAX(Calendar[date]), -3, MONTH))",
    ],
)
def test_sql_without_any_period_logic_for_a_period_function_is_rejected(dax):
    assert "time intelligence dropped" in detect_lost_dax_component(
        dax, "SUM(source.sales)"
    )
    # A window measure carries the period in its window, not in its SQL.
    assert detect_lost_dax_component(dax, "SUM(source.sales)", windowed=True) is None


@pytest.mark.parametrize(
    "dax",
    [
        "CALCULATE([Sales], ALL(Sales[channel]))",
        "CALCULATE([Sales], REMOVEFILTERS(Product))",
        "CALCULATE(SUM(Sales[x]), ALLEXCEPT(Sales, Sales[region]))",
        "DIVIDE([Sales], CALCULATE([Sales], REMOVEFILTERS(Product)))",
        "CALCULATE([Sales], ALL(Sales[channel]), ALL(Product))",
    ],
)
def test_sql_that_keeps_the_filter_the_dax_removes_is_rejected(dax):
    for sql in ("SUM(source.x)", "MEASURE(sales) / NULLIF(SUM(source.x), 0)"):
        assert "filter-context removal dropped" in detect_lost_dax_component(dax, sql)
    windowed_sql = "MEASURE(sales) / NULLIF(MEASURE(total), 0)"
    assert detect_lost_dax_component(dax, windowed_sql, windowed=True) is None


@pytest.mark.parametrize(
    "dax",
    [
        # the removal comes with a new filter: the existing behaviour is kept
        'CALCULATE([Sales], ALL(Sales[channel]), Sales[channel] = "Online")',
        'CALCULATE([Sales], Sales[channel] = "Online")',
        "CALCULATE([Sales])",
        "SUMX(ALL(Sales), Sales[x])",
    ],
)
def test_a_calculate_that_also_filters_is_not_this_check(dax):
    sql = "SUM(source.x) FILTER (WHERE source.channel = 'Online')"
    assert detect_lost_dax_component(dax, sql) is None


def test_the_verdict_and_its_reason_text_round_trip():
    bad = rejection_reason(
        "CALCULATE([S], T[c] = 1)", "CALCULATE(MEASURE(s), source.c = 1)"
    )
    assert bad == "untranslated DAX (SUMX/FILTER/CALCULATE)"
    assert rejected_because(not_emitted_reason(bad)) == bad
    assert rejected_because("No matching pattern") is None
    assert rejected_because(None) is None
    assert rejection_reason("SUM(T[x])", "SUM(source.x)") is None
    assert rejection_reason("SUM(T[x])", None) is None


def _measure(name, sql, category="single_table"):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="x",
        confidence="high",
        category=category,
    )


def test_a_decimal_or_a_dotted_text_value_is_not_an_undeclared_join_alias():
    """``0.8`` was read as a column of the join ``0`` and the measure left out of the view."""
    spec = MetricViewSpec(
        fact_table_key="Sales",
        source_table="c.s.sales",
        view_name="sales",
        comment="",
        joins=[],
        dimensions=[{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure("amount", "SUM(source.amount)", "base"),
            _measure(
                "weighted",
                "SUM(CASE WHEN source.channel = 'Online' THEN source.amount * 0.9 "
                "ELSE source.amount END)",
            ),
            _measure(
                "site", "SUM(source.amount) FILTER (WHERE source.channel = 'a.b')"
            ),
            _measure("ghost", "SUM(source.amount) FILTER (WHERE dim_x.kind = 'a')"),
        ],
        untranslatable=[],
    )
    written = emit_yaml(spec)
    assert "name: weighted" in written and "name: site" in written
    assert "name: ghost" not in written  # a real undeclared alias is still refused
