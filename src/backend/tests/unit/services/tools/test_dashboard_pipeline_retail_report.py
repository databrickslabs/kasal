"""The dashboard pipeline offline, end to end, on the benchmark model ``synthetic_retail``:
report references -> PBI Visual-UCMV Mapper -> Dashboard Creator, with a synthetic report
that has slicers, a bookmark with a filter state, a visibility-toggle bookmark and a
drill-through page. Only the model call of the mapper and the Lakeview API are faked."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from src.services.tools.databricks_dashboard_creator_tool import (
    DatabricksDashboardCreatorTool,
)
from src.services.tools.metric_view_utils.sql_guard import is_read_only_select
from src.services.tools.pbi_visual_ucmv_mapper_tool import PBIVisualUCMVMapperTool

from .dashboard_creator_utils import retail_report_fixture as fx

_MODEL = Path(__file__).parents[3] / "benchmark" / "models" / fx.MODEL
SALES, RETURNS = fx.view_name("Sales"), fx.view_name("Returns")


def mapper_output(catalog=fx.CATALOG, schema=fx.SCHEMA):
    """Tool 94 on the report, with the model's reply given."""
    tool = PBIVisualUCMVMapperTool()
    with (
        patch.object(tool, "_authenticate", return_value=MagicMock()),
        patch.object(tool, "_call_llm", return_value=fx.model_reply(catalog, schema)),
    ):
        raw = tool._run(
            report_references_json=json.dumps(fx.report_references()),
            ucmv_output=json.dumps(fx.ucmv_output(catalog, schema)),
            catalog=catalog,
            schema_name=schema,
            dashboard_title=fx.TITLE,
        )
    return json.loads(raw)


def create_dashboard(mapped, **options):
    """Tool 95 against a fake Lakeview API: ``(tool output, dashboard it posted)``."""
    tool = DatabricksDashboardCreatorTool(
        visual_mappings_json=json.dumps(mapped),
        report_definition_json=json.dumps(fx.report_definition()),
        warehouse_id="wh-1",
        **options,
    )
    auth = MagicMock()
    auth.workspace_url = "https://test.azuredatabricks.net"
    auth.get_headers.return_value = {"Authorization": "Bearer test-token"}
    requests = MagicMock()
    responses = []
    for status, body in (
        (200, {"dashboards": []}),
        (201, {"dashboard_id": "dash-001"}),
        (200, {}),
    ):
        response = MagicMock(status_code=status, text="")
        response.json.return_value = body
        responses.append(response)
    requests.request.side_effect = responses
    with (
        patch.object(tool, "_authenticate", return_value=auth),
        patch.dict("sys.modules", {"requests": requests}),
    ):
        output = json.loads(tool._run())
    posted = requests.request.call_args_list[1].kwargs["json"]
    return output, json.loads(posted["serialized_dashboard"])


def _widgets(dashboard, title):
    page = next(p for p in dashboard["pages"] if p["displayName"] == title)
    return [entry["widget"] for entry in page["layout"]]


def _listing(dashboard, title):
    return [
        (w["name"], w["spec"]["widgetType"], w["queries"][0]["query"]["datasetName"])
        for w in _widgets(dashboard, title)
    ]


def test_the_report_is_on_the_benchmark_model():
    measures = json.loads((_MODEL / "measures.json").read_text("utf-8"))
    by_name = {m["original_name"]: m for m in measures}
    for shown, measure in fx.MEASURES.items():
        assert by_name[shown]["measure_name"] == measure
    related = json.loads((_MODEL / "relationships.json").read_text("utf-8"))
    tables = {r["from_table"] for r in related} | {r["to_table"] for r in related}
    assert set(fx.TABLES) <= tables
    for key in fx.METRIC_VIEWS:
        assert by_name and key in {m["proposed_allocation"] for m in measures}


def test_the_mapper_hands_over_every_dimension_of_the_mapped_views():
    mapped = mapper_output()
    assert mapped["summary"] == {
        "total_visuals": 7,
        "mapped": 7,
        "unmapped": 0,
        "slicers": 3,
        "skipped": 1,
    }
    assert mapped["view_dimensions"] == {
        SALES: list(fx.METRIC_VIEWS["Sales"]["dimensions"]),
        RETURNS: list(fx.METRIC_VIEWS["Returns"]["dimensions"]),
    }
    # no visual shows the country: only view_dimensions knows it
    assert not any("country" in m["dimensions"] for m in mapped["visual_mappings"])
    # the custom slicer visual is a slicer, not a visual to map
    assert [s["visual_id"] for s in mapped["slicers"]] == [
        "v_region_slicer",
        "v_channel_slicer",
        "v_year_slicer",
    ]


def test_end_to_end_dashboard_of_the_benchmark_report():
    output, dashboard = create_dashboard(
        mapper_output(), bookmark_mode="filter_defaults"
    )

    # ── pages: the three report pages, then one page per bookmark with a filter state
    assert [(p["name"], p["displayName"]) for p in dashboard["pages"]] == [
        ("page_Overview", "Overview"),
        ("page_Products", "Products"),
        ("page_Category_detail", "Category detail"),
        ("page_bm_bm_home", "Home market"),
        ("page_bm_bm_recent", "Recent years"),
    ]
    assert (output["page_count"], output["widget_count"], output["dataset_count"]) == (
        5,
        22,
        6,
    )

    # ── widget list of the report pages
    assert _listing(dashboard, "Overview") == [
        ("f_Overview_region", "filter-multi-select", "ds_ucm_returns"),
        ("f_Overview_channel", "filter-multi-select", "ds_ucm_sales"),
        ("w_v_sales_card_counter", "counter", "ds_ucm_sales"),
        ("w_v_region_bar_bar", "bar", "ds_ucm_sales"),
        ("w_v_year_line_line", "line", "ds_ucm_sales"),
        ("w_v_returns_col_bar", "bar", "ds_ucm_returns"),
    ]
    assert _listing(dashboard, "Products") == [
        ("f_Products_year", "filter-multi-select", "ds_ucm_sales"),
        ("w_v_cat_pie_pie", "pie", "ds_ucm_sales"),
        ("w_v_cat_table_table", "table", "ds_ucm_sales"),
    ]

    # ── filters: the region slicer reaches both metric views, the custom slicer one
    region, channel = _widgets(dashboard, "Overview")[:2]
    assert [q["query"]["datasetName"] for q in region["queries"]] == [
        "ds_ucm_returns",
        "ds_ucm_sales",
    ]
    assert [q["query"]["datasetName"] for q in channel["queries"]] == ["ds_ucm_sales"]
    assert "selection" not in region["spec"]  # a slicer has no default

    # ── bookmark with value selections: an interactive page with pre-set filters
    assert _listing(dashboard, "Home market") == [
        ("f_bm1_country", "filter-multi-select", "ds_ucm_returns"),
        ("f_bm1_region", "filter-multi-select", "ds_ucm_returns"),
        ("f_bm1_Overview_channel", "filter-multi-select", "ds_ucm_sales"),
        ("w_bm1_v_sales_card_counter", "counter", "ds_ucm_sales"),
        ("w_bm1_v_region_bar_bar", "bar", "ds_ucm_sales"),
        ("w_bm1_v_year_line_line", "line", "ds_ucm_sales"),
        ("w_bm1_v_returns_col_bar", "bar", "ds_ucm_returns"),
    ]
    country, home_region, repeated = _widgets(dashboard, "Home market")[:3]
    assert country["spec"]["selection"] == {
        "defaultSelection": {
            "values": {"dataType": "STRING", "values": [{"value": "Germany"}]}
        }
    }
    assert home_region["spec"]["selection"]["defaultSelection"]["values"]["values"] == [
        {"value": "North"}
    ]
    # the filter on the country, a column no visual shows, reaches both metric views
    assert [
        (q["query"]["datasetName"], q["query"]["fields"][0]["name"])
        for q in country["queries"]
    ] == [("ds_ucm_returns", "country"), ("ds_ucm_sales", "country")]
    assert "selection" not in repeated["spec"]  # the page's other slicer, as it was

    # ── bookmark with a comparison: a static copy, the filter in every dataset query
    recent = _listing(dashboard, "Recent years")
    assert [name for name, _, _ in recent] == [
        "w_bm2_v_sales_card_counter",
        "w_bm2_v_region_bar_bar",
        "w_bm2_v_year_line_line",
        "w_bm2_v_returns_col_bar",
    ]
    queries = {d["name"]: d["query"] for d in dashboard["datasets"] if "query" in d}
    assert set(queries) == {dataset for _, _, dataset in recent}
    assert queries["ds_ucm_sales_bm2_v_region_bar"] == (
        "SELECT `region`, MEASURE(`sales_amount`) AS `sales_amount` FROM "
        "`main`.`kasal_benchmark`.`ucm_sales` WHERE `year` >= 2025 GROUP BY ALL"
    )
    assert all(
        is_read_only_select(q) and "`year` >= 2025" in q for q in queries.values()
    )
    assert [d["asset_name"] for d in dashboard["datasets"] if "asset_name" in d] == [
        RETURNS,
        SALES,
    ]

    # ── drill-through: the detail page is a drill target with a filter on the field
    assert _listing(dashboard, "Category detail") == [
        ("f_Category_detail_category", "filter-multi-select", "ds_ucm_sales"),
        ("w_v_detail_table", "table", "ds_ucm_sales"),
    ]

    # ── bookmark and drill-through outcomes
    features = {f["name"]: f for f in output["feature_outcomes"]}
    assert {name: f["status"] for name, f in features.items()} == {
        "Product[category]": "drill_through",
        "Home market": "filter_page",
        "Recent years": "page_copy",
        "Hide trend": "unsupported",
    }
    assert "visibility toggle" in features["Hide trend"]["note"]
    drill = features["Product[category]"]
    assert "readers drill from 2 on 'Products'" in drill["note"]
    assert drill["url_parameter"] == "f_page_Category_detail~f_Category_detail_category"

    # ── coverage: per visual and per page
    assert output["visual_coverage"] == {
        "total": 11,
        "by_status": {"decorative": 1, "filter": 3, "mapped": 7},
        "migrated_pct": 100.0,
    }
    pages = {row["page"]: row for row in output["page_coverage"]}
    assert {
        page: (row["visuals"], row["by_status"], row["migrated_pct"])
        for page, row in pages.items()
    } == {
        "Overview": (7, {"decorative": 1, "filter": 2, "mapped": 4}, 100.0),
        "Products": (3, {"filter": 1, "mapped": 2}, 100.0),
        "Category detail": (1, {"mapped": 1}, 100.0),
    }
    assert [(f["name"], f["status"]) for f in pages["Overview"]["features"]] == [
        ("Home market", "filter_page"),
        ("Recent years", "page_copy"),
        ("Hide trend", "unsupported"),
    ]
    assert [f["status"] for f in pages["Category detail"]["features"]] == [
        "drill_through"
    ]
    assert (
        "| bookmark | Home market | Overview | filter_page | Home market |"
        in output["coverage_report"]
    )


def test_without_the_views_dimensions_the_country_filter_cannot_be_placed():
    # what an older mapper output gives: the bookmark's page has no widget left
    mapped = mapper_output()
    del mapped["view_dimensions"]
    output, dashboard = create_dashboard(mapped)
    home = next(f for f in output["feature_outcomes"] if f["name"] == "Home market")
    assert home["status"] == "unmapped"
    assert "no known dimension for Store[country]" in home["note"]
    assert "Home market" not in [p["displayName"] for p in dashboard["pages"]]


def test_static_copies_on_request():
    output, dashboard = create_dashboard(mapper_output(), bookmark_mode="static_copy")
    home = next(f for f in output["feature_outcomes"] if f["name"] == "Home market")
    assert home["status"] == "page_copy"
    names = [
        w["queries"][0]["query"]["datasetName"]
        for w in _widgets(dashboard, "Home market")
    ]
    queries = {d["name"]: d.get("query", "") for d in dashboard["datasets"]}
    assert len(names) == 4 and all(
        "WHERE `country` IN ('Germany') AND `region` IN ('North')" in queries[name]
        for name in names
    )


def _widget(dashboard, page, name_part):
    return next(w for w in _widgets(dashboard, page) if name_part in w["name"])


def test_the_mapper_takes_the_titles_the_report_sets_over_the_models_ids():
    # the stubbed model reply names every chart after its visual id ("Region Bar")
    mapped = {m["visual_id"]: m for m in mapper_output()["visual_mappings"]}
    assert mapped["v_sales_card"]["chart_title"] == "Total sales"
    assert mapped["v_sales_card"]["title_shown"] is True
    assert mapped["v_region_bar"]["chart_title"] == ""
    assert mapped["v_region_bar"]["title_shown"] is False
    # no title object: Power BI's automatic title, from the fields
    assert (
        mapped["v_year_line"]["chart_title"] == "Sales Amount and Gross Margin by year"
    )
    assert mapped["v_returns_col"]["chart_title"] == "Returned Units by category"


def test_the_creator_puts_the_titles_and_number_formats_on_the_widgets():
    _, dashboard = create_dashboard(mapper_output(), bookmark_mode="filter_defaults")

    card = _widget(dashboard, "Overview", "v_sales_card")
    assert card["spec"]["frame"] == {"showTitle": True, "title": "Total sales"}
    assert card["spec"]["encodings"]["value"]["format"] == {
        "type": "number-plain",
        "abbreviation": "none",
        "decimalPlaces": {"type": "max", "places": 0},
    }
    assert _widget(dashboard, "Overview", "v_region_bar")["spec"]["frame"] == {
        "showTitle": False
    }
    assert _widget(dashboard, "Overview", "v_year_line")["spec"]["frame"]["title"] == (
        "Sales Amount and Gross Margin by year"
    )

    table = _widget(dashboard, "Products", "v_cat_table")["spec"]["encodings"][
        "columns"
    ]
    by_field = {c["fieldName"]: c for c in table}
    assert by_field["sales_amount"]["format"] == {
        "type": "number-plain",
        "abbreviation": "none",
        "decimalPlaces": {"type": "max", "places": 0},
    }
    assert by_field["units_sold"]["format"]["decimalPlaces"] == {
        "type": "exact",
        "places": 0,
    }
    assert "numberFormat" not in by_field["units_sold"]

    detail = _widget(dashboard, "Category detail", "v_detail")["spec"]["encodings"][
        "columns"
    ]
    assert {c["fieldName"]: c for c in detail}["gross_margin"]["format"] == {
        "type": "number-currency",
        "currencyCode": "EUR",
        "abbreviation": "none",
        "decimalPlaces": {"type": "exact", "places": 2},
    }


# ── a harder made-up report: what the first real reports had and the fixture lacked ──

# visual id, page, type, measures, columns, roles, sync group
_EXTRA = [
    ("v_year_slicer_2", "Overview", "slicer", [], ["Calendar.year"],
     {"Values": ["Calendar.year"]}, "Year"),
    ("g_cards", "Overview", "group", [], [], None, ""),
    ("v_notes_text", "Notes", "textbox", [], [], None, ""),
    ("v_selector_card", "Products", "card", ["Selected Metric"], [], None, ""),
    ("v_filtered_card", "Products", "card", ["Units Sold"], ["Mapping.metric_label"],
     {"Values": ["Sales.Units Sold"]}, ""),
    ("v_gauge", "Products", "linearGauge9F2B3C", ["Gross Margin"], [], None, ""),
]  # fmt: skip


def _extended_references():
    """The benchmark report plus: the year slicer synced onto ``Overview`` (sync group
    ``Year``), a visual group, a page of text only, a card on a selector measure no view
    has, a card whose visual-level filter is on a disconnected table, and a custom gauge."""
    refs = fx.report_references()
    for v in refs["visuals"]:
        if v["visual_id"] == "v_year_slicer":
            v["sync_group"] = "Year"
    for vid, page, vtype, measures, columns, roles, group in _EXTRA:
        item = {
            "visual_id": vid,
            "page_name": page,
            "visual_type": vtype,
            "measures": measures,
            "tables": sorted({c.split(".")[0] for c in columns}),
            "columns": columns,
            "title": "",
            "title_shown": True,
        }
        if roles:
            item["roles"] = roles
        if group:
            item["sync_group"] = group
        refs["visuals"].append(item)
    refs["pages"].append({"page_name": "Notes"})
    return refs


def _extended_mapping():
    tool = PBIVisualUCMVMapperTool()
    with patch.object(tool, "_call_llm") as call:
        raw = tool._run(
            report_references_json=json.dumps(_extended_references()),
            ucmv_output=json.dumps(fx.ucmv_output()),
            catalog=fx.CATALOG,
            schema_name=fx.SCHEMA,
            dashboard_title=fx.TITLE,
        )
    call.assert_not_called()  # every match is by name; the model is off by default
    return json.loads(raw)


def test_the_harder_report_every_visual_has_a_status_and_a_reason():
    mapped = _extended_mapping()
    by_id = {m["visual_id"]: m for m in mapped["visual_mappings"]}
    assert by_id["v_selector_card"]["unmapped_reason"] == (
        "measure(s) in no deployed metric view: Selected Metric"
    )
    assert by_id["v_filtered_card"]["match_notes"] == [
        "visual-level filter on Mapping.metric_label not carried"
    ]
    assert mapped["pages"] == ["Overview", "Products", "Category detail", "Notes"]

    output, dashboard = create_dashboard(mapped)
    outcomes = {o["visual_id"]: o for o in output["visual_outcomes"]}
    assert outcomes["v_selector_card"]["status"] == "unmapped"
    assert outcomes["v_filtered_card"]["status"] == "approximated"
    assert outcomes["v_gauge"]["status"] == "approximated"
    assert "nearest standard widget" in outcomes["v_gauge"]["note"]
    assert outcomes["g_cards"]["status"] == "decorative"
    # the synced year slicer: one global filter for both pages
    for vid in ("v_year_slicer", "v_year_slicer_2"):
        assert outcomes[vid]["status"] == "filter"
        assert "sync group 'Year', 2 pages" in outcomes[vid]["note"]
    # every visual that is not rebuilt as it is says why
    assert all(
        o["note"]
        for o in output["visual_outcomes"]
        if o["status"] not in ("mapped", "decorative")
    )
    pages = [(p["displayName"], p.get("pageType")) for p in dashboard["pages"]]
    assert ("Notes", "PAGE_TYPE_CANVAS") in pages
    assert ("Global filters", "PAGE_TYPE_GLOBAL_FILTERS") in pages
    assert output["visual_coverage"] == {
        "total": 17,
        "by_status": {
            "approximated": 2,
            "decorative": 3,
            "filter": 4,
            "mapped": 7,
            "unmapped": 1,
        },
        "migrated_pct": 92.9,
    }
