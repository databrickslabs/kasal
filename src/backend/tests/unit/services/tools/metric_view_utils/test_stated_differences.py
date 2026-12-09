"""Stated differences (``stated_differences.py``): the window texts, the fixed what-if value, the comment suffix."""

from src.services.tools.metric_view_utils import stated_differences as sd
from src.services.tools.metric_view_utils.data_classes import MetricViewSpec, TranslationResult


def translated(name, window=None, stated="", note=""):
    return TranslationResult(
        measure_name=name, original_name=name, sql_expr="MEASURE(x)", is_translatable=True, skip_reason="",
        dax_expression="", confidence="high", category="single_table", window_spec=window,
        stated_difference=stated, what_if_note=note,
    )


PREVIOUS_MONTH = {"order": "Date_month", "range": "current", "offset": "-1 month", "semiadditive": "last"}
PRIOR_YEAR = {"order": "Date_year", "range": "current", "offset": "-1 year"}
TO_DATE = [{"order": "Date_month", "range": "cumulative", "reset": "Date_year"}]


def test_previous_period_and_prior_year_texts_are_differences():
    assert sd.window_difference(PREVIOUS_MONTH).startswith("previous period: correct only when grouped by Date_month")
    assert sd.window_difference(PRIOR_YEAR).startswith("prior year: correct only when grouped by Date_year")


def test_to_date_text_is_a_difference():
    assert sd.window_difference(TO_DATE).startswith("to-date total: correct only when grouped by Date_month")


def test_context_removal_and_semi_additive_are_not_differences():
    assert sd.window_difference([{"order": "Date_month", "range": "all"}]) == ""
    assert sd.window_difference({"order": "Date_month", "range": "last", "semiadditive": "last"}) == ""
    assert sd.window_difference(None) == ""


def test_apply_sets_windows_and_keeps_other_passes_statements():
    kept = translated("ranked", stated="rank over all data")
    spec = MetricViewSpec(
        fact_table_key="Sales", source_table="s.t.x", view_name="v", comment="", joins=[], dimensions=[],
        measures=[translated("pm", window=PREVIOUS_MONTH), kept, translated("plain")], untranslatable=[],
    )
    sd.apply({"Sales": spec})
    by_name = {m.measure_name: m for m in spec.measures}
    assert by_name["pm"].stated_difference.startswith("previous period")
    assert by_name["ranked"].stated_difference == "rank over all data"
    assert by_name["plain"].stated_difference == ""


def test_comment_suffix_skips_what_the_comment_already_carries():
    window = translated("pm", window=PREVIOUS_MONTH, stated="previous period")
    fixed = translated("rate", note=" · what-if x fixed", stated="fixed at 25; not interactive")
    rank = translated("top", stated="rank over all data; group by product")
    assert sd.comment_suffix(window) == ""
    assert sd.comment_suffix(fixed) == ""
    assert sd.comment_suffix(rank) == " · stated difference: rank over all data; group by product"
    assert sd.comment_suffix(translated("plain")) == ""


def test_what_if_fixed_text():
    assert sd.FIXED_TEXT.format(value=25) == "fixed at 25; not interactive"
