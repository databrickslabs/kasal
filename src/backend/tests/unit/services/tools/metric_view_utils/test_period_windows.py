"""Period measures in the pipeline: to-date totals and previous months, quarters and years.

Each is taken out of its DAX (``prior_year_dax``), translated without the shift, and given its
window in ``prior_year.add_windows``. The synthetic models here use a joined calendar, as the
prior-year tests do; the view's date dimensions are DATE_TRUNC of the calendar date.
"""

import pytest

from src.services.tools.metric_view_utils import prior_year, window_specs
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.yaml_measure_render import (
    _window_caveat,
    _window_lines,
)

CONFIG = {
    "join_key_map": {
        "Calendar": {
            "alias": "dim_calendar",
            "dim_key": "date",
            "dim_columns": ["year"],
        }
    }
}
JOINS = [{"name": "dim_calendar", "on": "source.order_date = dim_calendar.date"}]


def _entry(name: str, dax: str, home: str = "Fact") -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
        "all_allocations": [{"table": home, "role": "primary"}],
    }


def _measure(name: str, sql: str, dax: str = "", original: str | None = None):
    return TranslationResult(
        measure_name=name,
        original_name=original or name,
        sql_expr=sql,
        is_translatable=sql is not None,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="single_table",
    )


def _spec(dimensions: list[dict], measures: list, joins=JOINS) -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key="Fact",
        source_table="c.s.fact",
        view_name="fact",
        comment="",
        joins=list(joins),
        dimensions=dimensions,
        measures=measures,
        untranslatable=[],
    )


def _translate(
    dax: str, original: str = "Sales X"
) -> tuple[list[dict], MetricViewSpec]:
    """A view with one translated measure whose DAX is ``dax``, after the shift is taken out."""
    mapping = [_entry(original, dax)]
    prior_year.take_out_shifts(mapping, CONFIG)
    spec = _spec(
        [{"name": "country", "expr": "source.country"}],
        [_measure("sales_x", "SUM(source.amount)", "", original)],
    )
    prior_year.add_windows({"Fact": spec}, mapping, CONFIG)
    return mapping, spec


def _dimension(spec: MetricViewSpec, name: str) -> dict:
    return next(d for d in spec.dimensions if d["name"] == name)


def test_year_to_date_is_cumulative_over_the_month_and_reset_by_the_year():
    _, spec = _translate("TOTALYTD(SUM(Fact[amount]), Calendar[Date])")
    windowed = spec.measures[0]
    assert windowed.window_spec == [
        {"order": "date_month", "range": "cumulative"},
        {"order": "date_year", "range": "current"},
    ]
    assert _dimension(spec, "date_month")["expr"] == (
        "DATE_TRUNC('MONTH', TRY_CAST(dim_calendar.date AS DATE))"
    )
    assert _dimension(spec, "date_year")["expr"] == (
        "DATE_TRUNC('YEAR', TRY_CAST(dim_calendar.date AS DATE))"
    )
    assert windowed.dax_expression == "TOTALYTD(SUM(Fact[amount]), Calendar[Date])"


def test_quarter_and_month_to_date_reset_by_their_own_period():
    _, spec = _translate("CALCULATE(SUM(Fact[amount]), DATESQTD(Calendar[Date]))")
    assert spec.measures[0].window_spec == [
        {"order": "date_month", "range": "cumulative"},
        {"order": "date_quarter", "range": "current"},
    ]
    _, spec = _translate("TOTALMTD(SUM(Fact[amount]), Calendar[Date])")
    assert spec.measures[0].window_spec == [
        {"order": "date_day", "range": "cumulative"},
        {"order": "date_month", "range": "current"},
    ]
    assert _dimension(spec, "date_day")["expr"] == (
        "DATE_TRUNC('DAY', TRY_CAST(dim_calendar.date AS DATE))"
    )


def test_previous_month_is_an_offset_of_one_month_on_the_month():
    _, spec = _translate("CALCULATE(SUM(Fact[amount]), PREVIOUSMONTH(Calendar[Date]))")
    assert spec.measures[0].window_spec == {
        "order": "date_month",
        "range": "current",
        "offset": "-1 month",
        "semiadditive": "last",
    }


def test_previous_quarter_is_three_months_back_on_the_month():
    _, spec = _translate(
        "CALCULATE(SUM(Fact[amount]), DATEADD(Calendar[Date], -1, QUARTER))"
    )
    assert spec.measures[0].window_spec["offset"] == "-3 month"
    assert spec.measures[0].window_spec["order"] == "date_month"


def test_a_prior_year_on_a_joined_calendar_still_uses_the_year_offset():
    _, spec = _translate(
        "CALCULATE(SUM(Fact[amount]), DATEADD(Calendar[Date], -1, YEAR))"
    )
    assert spec.measures[0].window_spec["offset"] == "-1 year"


def test_a_period_key_view_does_not_take_a_month_step_as_a_year():
    # fiscper is a year-first key: a step of one key is a year, never a month.
    dimensions = [
        {"name": "fiscper", "expr": "source.fiscper"},
        {"name": "country", "expr": "source.country"},
    ]
    mapping = [
        _entry(
            "Sales PM", "CALCULATE(SUM(Fact[amount]), PREVIOUSMONTH(Calendar[Date]))"
        )
    ]
    prior_year.take_out_shifts(mapping, {})
    spec = _spec(
        dimensions,
        [_measure("sales_pm", "SUM(source.amount)", "", "Sales PM")],
        joins=[],
    )
    done = prior_year.add_windows({"Fact": spec}, mapping, {})
    assert done == {}  # no calendar joined: nothing a month window can order by
    assert spec.measures == [] and spec.untranslatable[0].window_spec is None
    assert "to-date" not in spec.untranslatable[0].skip_reason
    assert "no period a window can order by" in spec.untranslatable[0].skip_reason


def test_to_date_without_the_calendar_joined_is_not_emitted_with_the_reason():
    mapping = [_entry("Sales YTD", "TOTALYTD(SUM(Fact[amount]), Calendar[Date])")]
    prior_year.take_out_shifts(mapping, {})
    spec = _spec(
        [{"name": "country", "expr": "source.country"}],
        [_measure("sales_ytd", "SUM(source.amount)", "", "Sales YTD")],
        joins=[],
    )
    prior_year.add_windows({"Fact": spec}, mapping, {})
    assert spec.measures == []
    reason = spec.untranslatable[0].skip_reason
    assert reason.startswith(
        "to-date total: the view has no date a window can order by"
    )
    assert spec.untranslatable[0].window_spec is None


def test_a_refused_time_intelligence_measure_is_reported_with_its_reason():
    dax = 'TOTALYTD(SUM(Fact[amount]), Calendar[Date], "6/30")'
    mapping = [_entry("Sales FY", dax)]
    assert prior_year.take_out_shifts(mapping, CONFIG) == 0
    spec = _spec(
        [{"name": "country", "expr": "source.country"}],
        [_measure("sales_fy", "SUM(source.amount)", "", "Sales FY")],
    )
    prior_year.add_windows({"Fact": spec}, mapping, CONFIG)
    assert spec.measures == []
    measure = spec.untranslatable[0]
    assert measure.skip_reason.startswith("time intelligence not translated: TOTALYTD")
    assert measure.sql_expr is None and measure.is_translatable is False
    assert all(prior_year.REFUSED not in entry for entry in mapping)


def test_a_measure_that_reads_a_refused_one_goes_with_it():
    mapping = [
        _entry("Sales FY", 'TOTALYTD(SUM(Fact[amount]), Calendar[Date], "6/30")'),
        _entry("Gap", "[Sales FY] - 1"),
    ]
    prior_year.take_out_shifts(mapping, CONFIG)
    spec = _spec(
        [{"name": "country", "expr": "source.country"}],
        [
            _measure("sales_fy", "SUM(source.amount)", "", "Sales FY"),
            _measure("gap", "MEASURE(sales_fy) - 1", "[Sales FY] - 1", "Gap"),
        ],
    )
    prior_year.add_windows({"Fact": spec}, mapping, CONFIG)
    assert spec.measures == []
    assert {m.measure_name for m in spec.untranslatable} == {"sales_fy", "gap"}


def test_each_window_is_its_own_copy():
    # Two measures on the same calendar and shift share the order dimensions, not the windows.
    mapping = [
        _entry("Sales YTD", "TOTALYTD(SUM(Fact[amount]), Calendar[Date])"),
        _entry("Sales YTD 2", "TOTALYTD(SUM(Fact[qty]), Calendar[Date])"),
    ]
    prior_year.take_out_shifts(mapping, CONFIG)
    spec = _spec(
        [{"name": "country", "expr": "source.country"}],
        [
            _measure("sales_ytd", "SUM(source.amount)", "", "Sales YTD"),
            _measure("sales_ytd_2", "SUM(source.qty)", "", "Sales YTD 2"),
        ],
    )
    prior_year.add_windows({"Fact": spec}, mapping, CONFIG)
    first, second = (m.window_spec for m in spec.measures)
    assert first == second and first is not second
    first[0]["order"] = "changed"
    assert spec.measures[1].window_spec[0]["order"] == "date_month"


def test_the_to_date_window_is_written_without_semiadditive_and_the_offset_keeps_it():
    assert _window_lines(
        [
            {"order": "date_month", "range": "cumulative"},
            {"order": "date_year", "range": "current"},
        ]
    ) == [
        "    window:",
        "      - order: date_month",
        "        range: cumulative",
        "      - order: date_year",
        "        range: current",
    ]
    assert _window_lines(
        {
            "order": "date_month",
            "range": "current",
            "offset": "-1 month",
            "semiadditive": "last",
        }
    ) == [
        "    window:",
        "      - order: date_month",
        "        range: current",
        "        offset: -1 month",
        "        semiadditive: last",
    ]


def test_the_caveat_of_each_window_kind_says_where_it_is_read():
    ytd = _window_caveat(
        [
            {"order": "date_month", "range": "cumulative"},
            {"order": "date_year", "range": "current"},
        ]
    )
    assert "running total of date_month from the start of each date_year" in ytd
    assert "Group by date_month" in ytd and "coarser period" in ytd
    previous = _window_caveat(
        {
            "order": "date_month",
            "range": "current",
            "offset": "-1 month",
            "semiadditive": "last",
        }
    )
    assert "value 1 month before each date_month" in previous
    assert "prior year" not in previous
    prior_year_text = _window_caveat(
        {
            "order": "date_month",
            "range": "current",
            "offset": "-1 year",
            "semiadditive": "last",
        }
    )
    assert "prior year: the value one year before each date_month" in prior_year_text
    assert _window_caveat(None) == ""


def test_window_helpers_read_both_shapes():
    single = {"order": "week", "range": "current", "semiadditive": "last"}
    pair = [{"order": "m", "range": "cumulative"}, {"order": "y", "range": "current"}]
    assert window_specs.orders(single) == ["week"]
    assert window_specs.orders(pair) == ["m", "y"]
    assert window_specs.reset_order(pair) == "y"
    assert window_specs.is_cumulative(pair) and not window_specs.is_cumulative(single)
    assert window_specs.specs(None) == []
    assert window_specs.is_offset({"order": "m", "offset": -1}) is True


@pytest.mark.parametrize(
    "dax",
    [
        "CALCULATE(SUM(Fact[amount]), PREVIOUSQUARTER(Calendar[Date]))",
        "TOTALYTD(SUM(Fact[amount]), Calendar[Date], ALL(Calendar))",
    ],
)
def test_refused_shapes_are_not_taken_out(dax):
    mapping = [_entry("Sales", dax)]
    assert prior_year.take_out_shifts(mapping, CONFIG) == 0
    assert mapping[0]["dax_expression"] == dax
    assert prior_year.REFUSED in mapping[0]


def test_the_validator_accepts_each_window_that_states_the_dax_step():
    from src.services.tools.metric_view_validation_utils.prior_year_check import (
        judge_prior_year,
    )

    cumulative = [
        {"order": "date_month", "range": "cumulative"},
        {"order": "date_year", "range": "current"},
    ]
    previous = {
        "order": "date_month",
        "range": "current",
        "offset": "-1 month",
        "semiadditive": "last",
    }
    to_date = judge_prior_year(
        {"name": "x", "expr": "SUM(source.amount)", "window": cumulative},
        "TOTALYTD(SUM(Fact[amount]), Calendar[Date])",
    )
    assert to_date.status is None and "to-date" in to_date.reason
    month = judge_prior_year(
        {"name": "x", "expr": "MEASURE(sales)", "window": previous},
        "CALCULATE([Sales], PREVIOUSMONTH(Calendar[Date]))",
    )
    assert month.status == "VALID" and "previous period" in month.reason
    # a quarter's step is three months: a one-month window does not state it
    wrong = judge_prior_year(
        {"name": "x", "expr": "MEASURE(sales)", "window": previous},
        "CALCULATE([Sales], DATEADD(Calendar[Date], -1, QUARTER))",
    )
    assert wrong.status == "INVALID" and "3 months" in wrong.reason
    plain = judge_prior_year(
        {"name": "x", "expr": "SUM(source.amount)", "window": [cumulative[1]]},
        "TOTALYTD(SUM(Fact[amount]), Calendar[Date])",
    )
    assert plain.status == "INVALID" and "not cumulative" in plain.reason
