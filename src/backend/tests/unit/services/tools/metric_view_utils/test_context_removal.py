"""CALCULATE filters that remove the query's context, as ``range: all`` windows of the view.

Synthetic DAX and view specs only. The shapes the windows stand for were probed live on a scratch
schema (see ``src/docs/powerbi/tool-86-uc-metric-view-generator.md``).
"""

import pytest

from src.services.tools.metric_view_utils import context_removal as cr
from src.services.tools.metric_view_utils import translation_sentinels as sentinels
from src.services.tools.metric_view_utils import window_specs
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.replacing_filters import replacing_filter
from src.services.tools.metric_view_utils.untranslated_reasons import refine
from src.services.tools.metric_view_utils.yaml_measure_render import _window_lines
from src.services.tools.metric_view_validation_utils.prior_year_check import (
    judge_prior_year,
)

CALENDAR_JOIN = {
    "name": "calendar",
    "source": "cat.sch.calendar",
    "on": "source.Date = calendar.Date",
}


def _spec(dimensions, joins=(), measures=(), untranslatable=()):
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="cat.sch.sales",
        view_name="sales_view",
        comment="",
        joins=[dict(j) for j in joins],
        dimensions=[dict(d) for d in dimensions],
        measures=list(measures),
        untranslatable=list(untranslatable),
    )


def _measure(name, sql, *, dax="", removed=None, window=None, original=None):
    return TranslationResult(
        measure_name=name,
        original_name=original or name,
        sql_expr=sql,
        is_translatable=sql is not None,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="single_table",
        window_spec=window,
        removed_context=list(removed or []),
    )


# ── parsing the removal arguments ──────────────────────────────────────────────


def test_split_removals_reads_all_and_keeps_row_filters():
    kept, removed = cr.split_removals('ALL(Store[Type]), Sales[Status] = "Sold"')
    assert kept == ['Sales[Status] = "Sold"']
    assert removed == [{"table": "Store", "column": "Type"}]


def test_split_removals_reads_a_month_level_and_a_whole_table():
    _, removed = cr.split_removals(
        "ALL('Calendar'[Date].[Month]), REMOVEFILTERS(Store)"
    )
    assert removed == [
        {"table": "Calendar", "column": "Date", "level": "Month"},
        {"table": "Store"},
    ]


@pytest.mark.parametrize(
    "filter_text",
    [
        "ALLSELECTED('Calendar'[Date])",
        "ALL(Store[Type]), ALLSELECTED(Calendar)",
        "ALL(Store[Type] + 1)",
    ],
)
def test_split_removals_refuses_what_it_cannot_place(filter_text):
    assert cr.split_removals(filter_text) is None


def test_refusal_names_allselected():
    class Host:
        pass

    ref = {"ref_name": "Units Returned", "filter_text": "ALLSELECTED('Calendar'[Date])"}
    sql, reason = cr.translate_ref(Host(), ref, "Sales")
    assert sql is None
    assert reason.startswith("ALLSELECTED('Calendar'[Date])")
    assert "keeps the report's selections" in reason


# ── one aggregate ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "sql",
    [
        "SUM(source.amount)",
        "SUM(CASE WHEN source.status = 'Sold' THEN source.amount END)",
        "SUM(source.amount) FILTER (WHERE source.status = 'Sold')",
        "COUNT(DISTINCT source.customer_id)",
    ],
)
def test_single_aggregate_accepts_one_aggregate(sql):
    assert cr.single_aggregate(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SUM(source.a) / SUM(source.b)",
        "ROUND(SUM(source.a), 0)",
        "MEASURE(net) + 1",
        "SUM(SUM(source.a))",
        "",
        None,
    ],
)
def test_single_aggregate_refuses_ratios_and_sums_of_measures(sql):
    assert not cr.single_aggregate(sql)


# ── translation of a measure reference ─────────────────────────────────────────


class _Host:
    """The two methods of the DAX translator that ``translate_ref`` uses."""

    def __init__(self, resolved):
        self._resolved = resolved

    def _parse_calculate_filters(self, filter_text, table_key):
        return [] if not filter_text else [filter_text]

    def _resolve_measure_ref(self, ref_name, extra_filters):
        return self._resolved.get(ref_name)


def test_translate_ref_without_row_filters_points_at_the_view_measure():
    ref = {"ref_name": "Net Sales", "filter_text": "ALL('Calendar'[Date].[Month])"}
    sql, reason = cr.translate_ref(_Host({}), ref, "Sales")
    assert sql == "MEASURE(net_sales)"
    assert sentinels.split_sentinel(reason).removed_context == [
        {"table": "Calendar", "column": "Date", "level": "Month"}
    ]


def test_translate_ref_with_a_row_filter_resolves_the_aggregate():
    ref = {
        "ref_name": "Net Sales",
        "filter_text": 'ALL(Store[Type]), Sales[Status] = "Sold"',
    }
    host = _Host(
        {"Net Sales": "SUM(source.amount) FILTER (WHERE source.status = 'Sold')"}
    )
    sql, reason = cr.translate_ref(host, ref, "Sales")
    assert sql == "SUM(source.amount) FILTER (WHERE source.status = 'Sold')"
    assert sentinels.split_sentinel(reason).removed_context == [
        {"table": "Store", "column": "Type"}
    ]


def test_translate_ref_with_a_row_filter_refuses_a_ratio():
    ref = {
        "ref_name": "Return Rate",
        "filter_text": 'ALL(Store[Type]), Sales[status] = "Sold"',
    }
    host = _Host({"Return Rate": "SUM(source.a) / SUM(source.b)"})
    sql, reason = cr.translate_ref(host, ref, "Sales")
    assert sql is None
    assert "one aggregate" in reason


def test_a_ratio_without_row_filters_is_refused_when_the_view_is_placed():
    # The reference is the view's measure; its aggregate is checked once the view is known.
    spec = _spec(
        [{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure("return_rate", "SUM(source.a) / SUM(source.b)"),
            _measure(
                "rate_all",
                "MEASURE(return_rate)",
                removed=[{"table": "Sales", "column": "channel"}],
            ),
        ],
    )
    cr.apply_windows({"v": spec})
    assert [m.measure_name for m in spec.measures] == ["return_rate"]
    assert "return_rate is not one aggregate" in spec.untranslatable[0].skip_reason


# ── placing the windows in a view ──────────────────────────────────────────────


def test_month_level_is_a_window_over_the_view_month():
    spec = _spec(
        [
            {
                "name": "date_month",
                "expr": "DATE_TRUNC('MONTH', TRY_CAST(calendar.Date AS DATE))",
            }
        ],
        joins=[CALENDAR_JOIN],
    )
    target = {"table": "Calendar", "column": "Date", "level": "Month"}
    assert cr.dimensions_for(spec, target) == ["date_month"]


def test_month_level_without_a_month_dimension_is_refused():
    spec = _spec(
        [
            {
                "name": "date_year",
                "expr": "DATE_TRUNC('YEAR', TRY_CAST(calendar.Date AS DATE))",
            }
        ],
        joins=[CALENDAR_JOIN],
    )
    target = {"table": "Calendar", "column": "Date", "level": "Month"}
    assert "no month dimension" in cr.dimensions_for(spec, target)


def test_exposed_column_is_a_window_and_an_unexposed_one_changes_nothing():
    spec = _spec([{"name": "channel", "expr": "source.channel"}])
    assert cr.dimensions_for(spec, {"table": "Sales", "column": "channel"}) == [
        "channel"
    ]
    assert cr.dimensions_for(spec, {"table": "Sales", "column": "size"}) == []


def test_a_table_no_dimension_reads_changes_nothing():
    spec = _spec([{"name": "channel", "expr": "source.channel"}], joins=[CALENDAR_JOIN])
    assert cr.dimensions_for(spec, {"table": "Store", "column": "Type"}) == []


def test_a_derived_dimension_on_the_column_is_refused_not_guessed():
    spec = _spec(
        [
            {
                "name": "channel_label",
                "expr": "CASE WHEN source.channel = 'x' THEN 'a' END",
            }
        ]
    )
    found = cr.dimensions_for(spec, {"table": "Sales", "column": "channel"})
    assert isinstance(found, str) and "derived dimension" in found


def test_a_plain_dimension_on_another_column_does_not_block_the_removal():
    spec = _spec(
        [
            {"name": "channel", "expr": "source.channel"},
            {"name": "order_date", "expr": "source.order_date"},
        ]
    )
    assert cr.dimensions_for(spec, {"table": "Sales", "column": "channel"}) == [
        "channel"
    ]


def test_apply_windows_places_range_all_and_demotes_a_ratio():
    spec = _spec(
        [{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure(
                "sales_all",
                "SUM(source.amount)",
                removed=[{"table": "Sales", "column": "channel"}],
                dax="CALCULATE(SUM(Sales[amount]), ALL(Sales[channel]))",
            ),
            _measure(
                "ratio_all",
                "SUM(source.a) / SUM(source.b)",
                removed=[{"table": "Sales", "column": "channel"}],
            ),
        ],
    )
    placed = cr.apply_windows({"sales": spec})
    assert placed == {"sales": ["sales_all"]}
    by_name = {m.measure_name: m for m in spec.measures}
    assert by_name["sales_all"].window_spec == [{"order": "channel", "range": "all"}]
    assert by_name["sales_all"].removed_context == []
    assert [m.measure_name for m in spec.untranslatable] == ["ratio_all"]
    assert "one aggregate" in spec.untranslatable[0].skip_reason


def test_apply_windows_identity_keeps_the_measure_without_a_window():
    spec = _spec(
        [{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure(
                "m",
                "SUM(source.amount)",
                removed=[{"table": "Store", "column": "Type"}],
            )
        ],
    )
    assert cr.apply_windows({"v": spec}) == {}
    assert spec.measures[0].window_spec is None
    assert spec.measures[0].removed_context == []


def test_a_measure_reading_a_demoted_measure_goes_with_it():
    spec = _spec(
        [{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure(
                "base_ratio",
                "SUM(source.a) / SUM(source.b)",
                removed=[{"table": "Sales", "column": "channel"}],
            ),
            _measure("reader", "MEASURE(base_ratio) * 2"),
        ],
    )
    cr.apply_windows({"v": spec})
    assert spec.measures == []
    assert {m.measure_name for m in spec.untranslatable} == {"base_ratio", "reader"}


def test_removal_over_a_measure_of_the_view_windows_that_measure():
    spec = _spec(
        [{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure(
                "net", "SUM(CASE WHEN source.status = 'Sold' THEN source.amount END)"
            ),
            _measure(
                "net_all",
                "MEASURE(net)",
                removed=[{"table": "Sales", "column": "channel"}],
            ),
        ],
    )
    cr.apply_windows({"v": spec})
    net_all = next(m for m in spec.measures if m.measure_name == "net_all")
    assert net_all.sql_expr == "MEASURE(net)"
    assert net_all.window_spec == [{"order": "channel", "range": "all"}]


def test_removal_over_a_measure_not_in_the_view_is_refused():
    spec = _spec(
        [{"name": "channel", "expr": "source.channel"}],
        measures=[
            _measure(
                "net_all",
                "MEASURE(absent)",
                removed=[{"table": "Sales", "column": "channel"}],
            )
        ],
    )
    cr.apply_windows({"v": spec})
    assert spec.measures == []
    assert "not translated in this view" in spec.untranslatable[0].skip_reason


# ── replacing filters become windows ───────────────────────────────────────────


def test_replacing_filter_on_an_exposed_column_gets_a_range_all_window():
    spec = _spec([{"name": "status", "expr": "source.status"}])
    measure = _measure(
        "sold",
        "SUM(CASE WHEN source.status = 'Sold' THEN source.amount END)",
        dax='CALCULATE(SUM(Sales[amount]), Sales[status] = "Sold")',
    )
    spec.measures.append(measure)
    assert replacing_filter(spec, measure.dax_expression) is not None
    done = cr.replacing_windows({"v": spec})
    assert done == {"v": ["sold"]}
    assert measure.window_spec == [{"order": "status", "range": "all"}]
    assert window_specs.covers_all(measure.window_spec, ["status"])


def test_replacing_filter_on_a_ratio_is_left_with_its_caveat():
    spec = _spec([{"name": "status", "expr": "source.status"}])
    measure = _measure(
        "share",
        "SUM(CASE WHEN source.status = 'Sold' THEN source.amount END) / SUM(source.amount)",
        dax='DIVIDE(CALCULATE(SUM(Sales[amount]), Sales[status] = "Sold"), SUM(Sales[amount]))',
    )
    spec.measures.append(measure)
    assert cr.replacing_windows({"v": spec}) == {}
    assert measure.window_spec is None


# ── window specs and the YAML ──────────────────────────────────────────────────


def test_range_all_windows_are_recognised_and_carry_no_semiadditive():
    window = [{"order": "channel", "range": "all"}]
    assert window_specs.only_all(window)
    assert not window_specs.only_all(
        [*window, {"order": "d", "range": "current", "offset": -1}]
    )
    lines = _window_lines(window)
    assert lines == ["    window:", "      - order: channel", "        range: all"]


def test_prior_year_check_does_not_judge_a_context_removal_window():
    measure = {
        "name": "wif_sales",
        "expr": "MEASURE(net_sales)",
        "window": [{"order": "Date_month", "range": "all"}],
    }
    assert (
        judge_prior_year(
            measure, "CALCULATE([Net Sales], ALL('Calendar'[Date].[Month]))"
        )
        is None
    )


# ── the named reasons ──────────────────────────────────────────────────────────


def _untranslated(name, dax, reason="No matching pattern"):
    return TranslationResult(
        measure_name=name.lower().replace(" ", "_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason=reason,
        dax_expression=dax,
        confidence="none",
        category="unassigned",
    )


def test_reasons_name_the_untranslated_measure_a_measure_depends_on():
    spec = _spec(
        [],
        untranslatable=[
            _untranslated("Top N", "RANKX(ALL(Product[Product]), [Net Sales])"),
            _untranslated("Top 3", "IF([Top N] < 4, [Net Sales], 0)"),
            _untranslated(
                "Lone", "[Net Sales] + 1 * 0 + MAX(Sales[x]) * 0 + [Other Thing]"
            ),
        ],
    )
    refine({"v": spec})
    reasons = {m.original_name: m.skip_reason for m in spec.untranslatable}
    assert reasons["Top N"].startswith("RANKX over a dimension")
    assert reasons["Top 3"] == "depends on [Top N], which is not translated"
    assert reasons["Lone"] == "No matching pattern"


def test_reasons_name_text_results_iterators_and_visual_functions():
    spec = _spec(
        [],
        untranslatable=[
            _untranslated("Label", 'IF([x] < 0.2, "#D64550", "#1AAB40")'),
            _untranslated("Avg Deal", "AVERAGEX(Opportunities, [Revenue Won])"),
            _untranslated("Scoped", "IF(ISINSCOPE(Product[Product]), 1, 0)"),
        ],
    )
    refine({"v": spec})
    reasons = {m.original_name: m.skip_reason for m in spec.untranslatable}
    assert reasons["Label"].startswith("a conditional text result")
    assert reasons["Avg Deal"].startswith("a row iterator over a measure")
    assert reasons["Scoped"].startswith("ISINSCOPE")


def test_a_rule_reason_is_not_replaced():
    spec = _spec(
        [],
        untranslatable=[
            _untranslated(
                "Fmt", 'FORMAT([x], "0")', reason="FORMAT function (display-only)"
            )
        ],
    )
    refine({"v": spec})
    assert spec.untranslatable[0].skip_reason == "FORMAT function (display-only)"


# ── the sentinels a rule returns ───────────────────────────────────────────────


def test_split_sentinel_maps_each_kind():
    assert (
        sentinels.split_sentinel("__SAMEPERIODLASTYEAR__").window_spec["range"]
        == "trailing 12 month"
    )
    window = sentinels.split_sentinel(
        "__WINDOW__:order=fiscper;range=current;semiadditive=last"
    ).window_spec
    assert window["order"] == "fiscper"
    plain = sentinels.split_sentinel("No matching pattern")
    assert plain.skip_reason == "No matching pattern" and plain.window_spec is None
    assert sentinels.is_sentinel("__REMOVED__:[]") and not sentinels.is_sentinel(
        "FORMAT"
    )
