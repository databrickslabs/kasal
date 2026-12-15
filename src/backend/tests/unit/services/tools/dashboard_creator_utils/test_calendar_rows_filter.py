"""The dashboard side of the calendar rows (``calendar_rows_filter.py``): which widgets leave the
calendar's rows out, and how, in each dataset mode."""

import json

from src.services.tools.dashboard_creator_utils.build import build_dashboard
from src.services.tools.dashboard_creator_utils.calendar_rows_filter import (
    FILTERED,
    NOT_FILTERED,
    fact_row_dimension,
    mark_mappings,
    view_facts,
)
from src.services.tools.pbi_visual_ucmv_mapper_tool import PBIVisualUCMVMapperTool

VIEW = "cat.sch.fact_sales"
SPEC = {
    "joins": [
        {
            "name": "dim_customer",
            "source": "cat.sch.c",
            "on": "source.customer_key = dim_customer.customer_key",
        },
        {
            "name": "dim_calendar",
            "source": "cat.sch.d",
            "on": "source._kasal_calendar_key = dim_calendar.date",
        },
    ],
    "dimensions": [
        {"name": "nation", "expr": "dim_customer.nation"},
        {"name": "order_date", "expr": "dim_calendar.date"},
        {
            "name": "date_month",
            "expr": "DATE_TRUNC('MONTH', TRY_CAST(dim_calendar.date AS DATE))",
        },
        {"name": "order_key", "expr": "source.order_key"},
        {"name": "calendar_key", "expr": "source._kasal_calendar_key"},
        {"name": "kasal_fact_row", "expr": "COALESCE(source._kasal_fact_row, 0)"},
    ],
}


def mapping(visual_id, dims, page="P"):
    return {
        "visual_id": visual_id,
        "page_name": page,
        "visual_type": "tableEx",
        "ucmv_view": VIEW,
        "dimensions": dims,
        "measures": ["discount_pct"],
    }


def test_view_facts_names_the_calendar_dimensions():
    facts = view_facts(SPEC)
    assert facts == {
        "fact_row_dimension": "kasal_fact_row",
        "calendar_dimensions": ["order_date", "date_month", "calendar_key"],
    }


def test_a_view_without_calendar_rows_has_no_facts():
    plain = {**SPEC, "dimensions": SPEC["dimensions"][:-1]}
    assert view_facts(plain) is None
    no_join = {**SPEC, "joins": SPEC["joins"][:1]}
    assert view_facts(no_join) is None


def test_only_a_grouping_with_a_dimension_that_is_not_the_calendars_is_filtered():
    facts = view_facts(SPEC)
    assert fact_row_dimension(["nation"], facts) == "kasal_fact_row"
    assert fact_row_dimension(["nation", "date_month"], facts) == "kasal_fact_row"
    assert (
        fact_row_dimension(["order_key"], facts) == "kasal_fact_row"
    )  # a fact column: NULL there
    assert fact_row_dimension(["date_month"], facts) == ""
    assert fact_row_dimension([], facts) == ""
    assert fact_row_dimension(["nation"], None) == ""


def test_metric_view_mode_filters_a_widget_no_page_filter_reaches():
    mappings = [mapping("by_nation", ["nation"]), mapping("by_month", ["date_month"])]
    mark_mappings(mappings, {VIEW: view_facts(SPEC)})
    dashboard, outcomes = build_dashboard(mappings)
    queries = [d["query"] for d in dashboard["datasets"] if "query" in d]
    assert queries == [
        "SELECT `nation`, MEASURE(`discount_pct`) AS `discount_pct` FROM `cat`.`sch`.`fact_sales` "
        "WHERE `kasal_fact_row` = 1 GROUP BY ALL"
    ]
    assert outcomes[0]["note"] == FILTERED
    # The month widget keeps the metric-view dataset, and so every month of the calendar.
    assert any(d.get("asset_name") == VIEW for d in dashboard["datasets"])
    assert outcomes[1]["note"] == ""


def test_metric_view_mode_keeps_the_page_filter_working():
    # A slicer on the page reaches the view: a widget on its own SQL dataset would no longer follow
    # it, so the widget keeps the metric-view dataset and the outcome says the empty member shows.
    mappings = [mapping("by_nation", ["nation"])]
    mark_mappings(mappings, {VIEW: view_facts(SPEC)})
    slicer = {
        "page_name": "P",
        "visual_id": "year_slicer",
        "fields": [
            {"column": "Dim_Calendar.year", "dimension": "year", "views": [VIEW]}
        ],
    }
    dashboard, outcomes = build_dashboard(mappings, [slicer])
    assert not any("query" in d for d in dashboard["datasets"])
    assert outcomes[-1]["note"] == NOT_FILTERED


def test_sql_mode_adds_the_condition_to_the_visuals_dataset():
    mappings = [mapping("by_nation", ["nation"]), mapping("by_month", ["date_month"])]
    mark_mappings(mappings, {VIEW: view_facts(SPEC)})
    dashboard, _ = build_dashboard(mappings, dataset_mode="sql")
    queries = [d["query"] for d in dashboard["datasets"]]
    assert queries[0].endswith("WHERE `kasal_fact_row` = 1 GROUP BY ALL")
    assert "WHERE" not in queries[1]


def test_the_mapper_marks_the_mappings_from_the_views_yaml():
    import yaml

    tool = PBIVisualUCMVMapperTool()
    ucmv = {
        "yaml": {"Fact_Sales": yaml.safe_dump(SPEC)},
        "deployment_results": {"Fact_Sales": {"view_name": VIEW}},
    }
    summaries = tool._build_ucmv_summaries(ucmv, "cat", "sch")
    assert (
        "kasal_fact_row" not in summaries[0]["dimensions"]
    )  # not offered to the model
    out = json.loads(
        tool._build_output(
            [mapping("by_nation", ["nation"]), mapping("by_month", ["date_month"])],
            "T",
            "cat",
            "sch",
            view_calendar_rows=tool._view_calendar_rows(ucmv, summaries),
        )
    )
    assert [m.get("fact_row_dimension") for m in out["visual_mappings"]] == [
        "kasal_fact_row",
        None,
    ]
