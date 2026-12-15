"""Stated differences (``stated_differences.py``): the window texts, the fixed what-if value, the comment suffix."""

import pytest

from src.services.tools.metric_view_utils import stated_differences as sd
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)


def translated(name, window=None, stated="", note=""):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr="MEASURE(x)",
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category="single_table",
        window_spec=window,
        stated_difference=stated,
        what_if_note=note,
    )


PREVIOUS_MONTH = {
    "order": "Date_month",
    "range": "current",
    "offset": "-1 month",
    "semiadditive": "last",
}
PRIOR_YEAR = {"order": "Date_year", "range": "current", "offset": "-1 year"}
TO_DATE = [{"order": "Date_month", "range": "cumulative", "reset": "Date_year"}]


def test_previous_period_and_prior_year_texts_are_differences():
    assert sd.window_difference(PREVIOUS_MONTH).startswith(
        "previous period: correct only when grouped by Date_month"
    )
    assert sd.window_difference(PRIOR_YEAR).startswith(
        "prior year: correct only when grouped by Date_year"
    )


def test_to_date_text_is_a_difference():
    assert sd.window_difference(TO_DATE).startswith(
        "to-date total: correct only when grouped by Date_month"
    )


def test_context_removal_and_semi_additive_are_not_differences():
    assert sd.window_difference([{"order": "Date_month", "range": "all"}]) == ""
    assert (
        sd.window_difference(
            {"order": "Date_month", "range": "last", "semiadditive": "last"}
        )
        == ""
    )
    assert sd.window_difference(None) == ""


def test_apply_sets_windows_and_keeps_other_passes_statements():
    kept = translated("ranked", stated="rank over all data")
    spec = MetricViewSpec(
        fact_table_key="Sales",
        source_table="s.t.x",
        view_name="v",
        comment="",
        joins=[],
        dimensions=[],
        measures=[translated("pm", window=PREVIOUS_MONTH), kept, translated("plain")],
        untranslatable=[],
    )
    sd.apply({"Sales": spec})
    by_name = {m.measure_name: m for m in spec.measures}
    assert by_name["pm"].stated_difference.startswith("previous period")
    assert by_name["ranked"].stated_difference == "rank over all data"
    assert by_name["plain"].stated_difference == ""


def test_comment_suffix_skips_what_the_comment_already_carries():
    window = translated("pm", window=PREVIOUS_MONTH, stated="previous period")
    fixed = translated(
        "rate", note=" · what-if x fixed", stated="fixed at 25; not interactive"
    )
    rank = translated("top", stated="rank over all data; group by product")
    assert sd.comment_suffix(window) == ""
    assert sd.comment_suffix(fixed) == ""
    assert (
        sd.comment_suffix(rank)
        == " · stated difference: rank over all data; group by product"
    )
    assert sd.comment_suffix(translated("plain")) == ""


def test_what_if_fixed_text():
    assert sd.FIXED_TEXT.format(value=25) == "fixed at 25; not interactive"


def _replacing_spec(measure):
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="s.t.x",
        view_name="v",
        comment="",
        joins=[{"name": "product", "source": "s.t.product"}],
        dimensions=[
            {"name": "channel", "expr": "source.channel"},
            {"name": "category", "expr": "product.category"},
        ],
        measures=[measure],
        untranslatable=[],
    )


def _filtered(dax, sql, window=None, category="llm_translated"):
    measure = translated("m", window=window)
    measure.dax_expression, measure.sql_expr, measure.category = dax, sql, category
    return measure


RATIO_DAX = (
    'DIVIDE(CALCULATE(SUM(Sales[a]), Product[category] = "Bikes"), SUM(Sales[a]))'
)
RATIO_SQL = (
    "SUM(source.a) FILTER (WHERE product.category = 'Bikes') / NULLIF(SUM(source.a), 0)"
)


@pytest.mark.parametrize("category", ["llm_translated", "single_table"])
def test_a_replacing_filter_no_window_places_is_a_stated_difference_whoever_translated_it(
    category,
):
    measure = _filtered(RATIO_DAX, RATIO_SQL, category=category)
    sd.apply({"Sales": _replacing_spec(measure)})
    assert measure.stated_difference.startswith(
        "replacing filter: grouped or filtered by category"
    )
    # The comment carries the caveat of replacing_filters; the suffix does not repeat it.
    assert sd.comment_suffix(measure) == ""


def test_a_replacing_filter_placed_by_its_window_is_not_a_difference():
    dax = 'CALCULATE(SUM(Sales[a]), Product[category] = "Bikes")'
    measure = _filtered(
        dax,
        "SUM(source.a) FILTER (WHERE product.category = 'Bikes')",
        window=[{"order": "category", "range": "all"}],
    )
    sd.apply({"Sales": _replacing_spec(measure)})
    assert measure.stated_difference == ""


def test_a_filter_on_a_column_the_view_has_no_dimension_for_is_not_a_difference():
    # No query of the view can group or filter by the column: replacing and intersecting agree.
    dax = 'CALCULATE(SUM(Sales[a]), Product[subcategory] = "Road")'
    measure = _filtered(
        dax, "SUM(source.a) FILTER (WHERE product.subcategory = 'Road')"
    )
    sd.apply({"Sales": _replacing_spec(measure)})
    assert measure.stated_difference == ""


@pytest.mark.parametrize(
    "dax",
    [
        "[Base] / [Total]",
        "DIVIDE([A], [B]) + [C] / [D]",
        "SUM(Sales[a]) / (SUM(Sales[b]) + 1)",
        "[Margin] / [Sales Amount]",
    ],
)
def test_a_plain_division_with_a_denominator_that_can_be_zero_is_a_difference(dax):
    assert sd.division_difference(dax) == sd.DIVISION_TEXT


@pytest.mark.parametrize(
    "dax",
    [
        "[Sales] * 100 / 2",
        "[Sales] / 100",
        "DIVIDE([A], [B], 0)",
        "SUM(Sales[a]) + 1",
        "'Sales/Net'[amount] * 2",
        "[Ratio / Share]",
        '"a / b" & [x]',
        "// [a] / [b]\n[c]",
        "/* [a] / [b] */ [c]",
    ],
)
def test_no_plain_division_is_not_a_difference(dax):
    assert sd.division_difference(dax) == ""


def test_a_plain_division_is_stated_on_the_measure_and_its_reader():
    ratio = _filtered("[Base] / [Total]", "MEASURE(base) / NULLIF(MEASURE(total), 0)")
    reader = _filtered("[Ratio] * 100", "MEASURE(ratio) * 100")
    reader.original_name = "Reader"
    reader.measure_name = "reader"
    ratio.original_name = "Ratio"
    spec = _replacing_spec(ratio)
    spec.measures.append(reader)
    sd.apply({"Sales": spec})
    sd.inherit({"Sales": spec})
    assert ratio.stated_difference == sd.DIVISION_TEXT
    assert sd.DIVISION_TEXT in reader.stated_difference


def test_keepfilters_intersects_and_is_not_a_difference():
    measure = _filtered(RATIO_DAX, RATIO_SQL)
    measure.keep_filters = True
    sd.apply({"Sales": _replacing_spec(measure)})
    assert measure.stated_difference == ""
