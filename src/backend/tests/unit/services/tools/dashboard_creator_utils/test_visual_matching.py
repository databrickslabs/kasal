"""Visual -> metric view by name, synced slicers as global filters, pages kept, view parameters.

Made-up views and visuals; no real report.
"""

import yaml

from src.services.powerbi.legacy_report import to_pbir_parts
from src.services.powerbi.visual_references import (
    sync_group,
    visual_roles,
    visual_type_of,
)
from src.services.tools.dashboard_creator_utils.build import build_pages, coverage
from src.services.tools.dashboard_creator_utils.visual_matching import (
    check_answer,
    mapping_of,
    match_visual,
    view_info,
)
from src.services.tools.dashboard_creator_utils.visual_types import rule_for

ORDERS = "main.shop.ucm_orders"
ORDERS_YAML = """version: 1.1
source: main.shop.orders
parameters:
  # Product[category]: pass 1 where Power BI's test is true; 0 (default): the grand total
  - name: isinscope_product_category
    data_type: int
    default: 0
dimensions:
  - name: category
    expr: product.category
  - name: order_year
    expr: source.year
  - name: region
    expr: store.region
measures:
  - name: net_sales
    expr: SUM(source.amount)
    comment: "PBI: Net Sales · dax#1"
  - name: share_of_category
    expr: CASE WHEN isinscope_product_category = 1 THEN SUM(source.amount) END
    comment: "PBI: Share of Category · dax#2"
  - name: amount
    expr: SUM(source.amount)
    comment: Aggregated column as measure (Sum)
"""
RETURNS = "main.shop.ucm_returns"
RETURNS_YAML = """version: 1.1
source: main.shop.returns
dimensions:
  - name: region
    expr: store.region
measures:
  - name: returned_units
    expr: SUM(source.qty)
    comment: "PBI: Returned Units · dax#3"
"""


def catalog():
    return [
        view_info(ORDERS, yaml.safe_load(ORDERS_YAML), ORDERS_YAML),
        view_info(RETURNS, yaml.safe_load(RETURNS_YAML), RETURNS_YAML),
    ]


def visual(vid, vtype, measures=(), columns=(), roles=None, page="Sales"):
    item = {
        "visual_id": vid,
        "page_name": page,
        "visual_type": vtype,
        "measures": list(measures),
        "columns": list(columns),
        "tables": [],
    }
    if roles is not None:
        item["roles"] = roles
    return item


# ── matching by name ─────────────────────────────────────────────────────────


def test_the_power_bi_name_in_the_comment_finds_the_measure():
    m, why = match_visual(
        visual("v1", "clusteredColumnChart", ["Net Sales"], ["Store.region"]),
        catalog(),
    )
    assert why == "" and m.view == ORDERS
    assert (m.measures, m.dimensions, m.notes) == (["net_sales"], ["region"], [])


def test_the_view_holding_the_measure_wins_over_one_holding_the_column():
    m, _ = match_visual(
        visual("v1", "barChart", ["Returned Units"], ["region"]), catalog()
    )
    assert m.view == RETURNS


def test_roles_tell_shown_columns_from_visual_filters():
    roles = {"Values": ["Measures.Net Sales"]}
    m, _ = match_visual(
        visual("v1", "card", ["Net Sales"], ["Mapping.KPI"], roles=roles), catalog()
    )
    assert m.dimensions == []
    assert m.notes == ["visual-level filter on Mapping.KPI not carried"]
    entry = mapping_of(visual("v1", "card"), m)
    assert entry["match_notes"] == m.notes


def test_a_measure_of_another_view_and_an_unknown_column_are_noted():
    m, _ = match_visual(
        visual(
            "v1",
            "tableEx",
            ["Net Sales", "Returned Units"],
            ["region", "Store.manager"],
        ),
        catalog(),
    )
    assert m.view == ORDERS and m.dimensions == ["region"]
    assert m.notes == [
        "measure Returned Units is in ucm_returns, not in this view",
        "column(s) not a dimension of this view: Store.manager",
    ]


def test_a_chart_keeps_as_many_columns_as_it_shows():
    roles = {
        "Category": ["Store.region"],
        "Series": ["Product.category"],
        "Tooltips": ["Calendar.year"],
        "Y": ["Measures.Net Sales"],
    }
    m, _ = match_visual(
        visual("v1", "pieChart", ["Net Sales"], ["region", "category", "year"], roles),
        catalog(),
    )
    assert m.dimensions == ["region"]
    assert "a pie holds 1: category" in m.notes[0]


def test_an_implicit_aggregate_reads_the_column_measure():
    roles = {"Category": ["Store.region"], "Y": ["Sum(Orders.amount)"]}
    m, _ = match_visual(visual("v1", "barChart", [], ["region"], roles), catalog())
    assert m.measures == ["amount"] and m.notes == []
    assert m.info == ["Sum(amount) read as the measure amount"]


def test_a_visual_whose_measures_are_in_no_view_is_not_mapped():
    m, why = match_visual(
        visual("v1", "card", ["Selector Label", "Wrapper %"]), catalog()
    )
    assert m is None
    assert why == "measure(s) in no deployed metric view: Selector Label, Wrapper %"
    assert mapping_of(visual("v1", "card"), None, why)["unmapped_reason"] == why


# ── selection parameters ────────────────────────────────────────────────────


def test_a_widget_grouped_by_the_tested_column_passes_the_parameter():
    m, _ = match_visual(
        visual("v1", "tableEx", ["Share of Category"], ["Product.category"]),
        catalog(),
    )
    assert m.parameters == {"isinscope_product_category": 1}
    assert m.notes == []  # exact: Power BI's test is true on every row
    assert "passes isinscope_product_category => 1" in m.info[0]


def test_a_widget_not_grouped_by_it_reads_the_default():
    m, _ = match_visual(visual("v1", "card", ["Share of Category"]), catalog())
    assert m.parameters == {}
    assert "at its default 0" in m.info[0]


def test_the_parameter_reaches_the_dataset_query():
    m, _ = match_visual(
        visual("v1", "tableEx", ["Share of Category"], ["Product.category"]),
        catalog(),
    )
    built = build_pages([mapping_of(visual("v1", "tableEx"), m)])
    (query,) = [d["query"] for d in built.datasets.items if "query" in d]
    assert query == (
        "SELECT `category`, MEASURE(`share_of_category`) AS `share_of_category` FROM "
        "`main`.`shop`.`ucm_orders`(isinscope_product_category => 1) GROUP BY ALL"
    )
    outcome = built.outcomes[0]
    assert outcome["status"] == "mapped"
    assert "page filters do not reach it" in outcome["note"]


# ── the model's answers ──────────────────────────────────────────────────────


def test_a_model_answer_is_kept_to_the_view_and_marked():
    m, why = check_answer(
        {"ucmv_view": ORDERS, "measures": ["amount", "invented"], "dimensions": ["x"]},
        visual("v1", "card", ["Revenue"]),
        catalog(),
    )
    assert why == "" and m.by == "model" and m.measures == ["amount"]
    assert m.dimensions == []
    assert m.notes[0].startswith("matched by the model, not by name")


def test_a_model_answer_with_another_power_bi_measure_is_refused():
    m, why = check_answer(
        {"ucmv_view": ORDERS, "measures": ["net_sales"]},
        visual("v1", "card", ["Gross Sales"]),
        catalog(),
    )
    assert m is None and "translates Net Sales" in why


# ── outcomes on the dashboard ────────────────────────────────────────────────


def _slicer(vid, page, group=""):
    item = {
        "visual_id": vid,
        "page_name": page,
        "visual_type": "slicer",
        "fields": [{"column": "region", "dimension": "region", "views": [ORDERS]}],
    }
    if group:
        item["sync_group"] = group
    return item


def _mapped(vid, page):
    m, _ = match_visual(visual(vid, "card", ["Net Sales"], page=page), catalog())
    return mapping_of(visual(vid, "card", page=page), m)


def test_a_synced_slicer_on_two_pages_is_one_global_filter():
    built = build_pages(
        [_mapped("c1", "Sales"), _mapped("c2", "Trend")],
        [_slicer("s1", "Sales", "Region"), _slicer("s2", "Trend", "Region")],
    )
    pages = {p["displayName"]: p for p in built.dashboard["pages"]}
    global_page = pages["Global filters"]
    assert global_page["pageType"] == "PAGE_TYPE_GLOBAL_FILTERS"
    (entry,) = global_page["layout"]
    assert entry["widget"]["spec"]["widgetType"] == "filter-multi-select"
    # no page filter besides
    assert all(
        not e["widget"]["name"].startswith("f_")
        for p in ("Sales", "Trend")
        for e in pages[p]["layout"]
    )
    slicers = [o for o in built.outcomes if o["visual_type"] == "slicer"]
    assert [o["status"] for o in slicers] == ["filter", "filter"]
    assert "sync group 'Region', 2 pages" in slicers[0]["note"]


def test_an_unsynced_slicer_stays_a_page_filter():
    built = build_pages([_mapped("c1", "Sales")], [_slicer("s1", "Sales")])
    names = [p["displayName"] for p in built.dashboard["pages"]]
    assert names == ["Sales"]


def test_a_page_with_nothing_rebuilt_is_kept_in_report_order():
    built = build_pages(
        [_mapped("c1", "Sales")], page_order=["Cover", "Sales", "Notes"]
    )
    pages = built.dashboard["pages"]
    assert [p["displayName"] for p in pages] == ["Cover", "Sales", "Notes"]
    cover = pages[0]["layout"]
    assert cover[0]["widget"]["multilineTextboxSpec"] == {"lines": ["## Cover"]}


def test_an_unmapped_visual_reports_the_mappers_reason():
    entry = mapping_of(visual("v1", "card"), None, "measure(s) in no view: X")
    built = build_pages([entry])
    assert built.outcomes[0]["note"] == "measure(s) in no view: X"
    assert coverage(built.outcomes)["by_status"] == {"unmapped": 1}


# ── tool 78 facts and the type table ─────────────────────────────────────────


def test_a_visual_group_is_a_group_and_decorative():
    assert visual_type_of({"name": "g", "visualGroup": {}}) == "group"
    assert rule_for("group").status == "decorative"


def test_roles_and_sync_group_are_read_from_pbir_and_legacy():
    pbir = {
        "visual": {
            "visualType": "slicer",
            "query": {
                "queryState": {
                    "Values": {"projections": [{"queryRef": "Store.region"}]}
                }
            },
            "syncGroup": {"groupName": "Region"},
        }
    }
    assert visual_roles(pbir) == {"Values": ["Store.region"]}
    assert sync_group(pbir) == "Region"
    legacy = {
        "singleVisual": {
            "projections": {"Values": [{"queryRef": "Store.region"}]},
            "syncGroup": {"groupName": "Region"},
        }
    }
    assert visual_roles(legacy) == {"Values": ["Store.region"]}
    assert sync_group(legacy) == "Region"


def test_the_legacy_conversion_keeps_the_sync_group():
    import base64
    import json

    container = {
        "config": json.dumps(
            {
                "name": "s1",
                "singleVisual": {
                    "visualType": "slicer",
                    "syncGroup": {"groupName": "Region", "fieldChanges": True},
                },
            }
        )
    }
    report = {"sections": [{"name": "p1", "visualContainers": [container]}]}
    part = {
        "path": "report.json",
        "payload": base64.b64encode(json.dumps(report).encode()).decode(),
    }
    parts = {p["path"]: p for p in to_pbir_parts([part])}
    raw = json.loads(
        base64.b64decode(parts["definition/pages/p1/visuals/s1/visual.json"]["payload"])
    )
    assert raw["visual"]["syncGroup"]["groupName"] == "Region"


def test_custom_visuals_get_the_nearest_widget_by_their_name():
    assert rule_for("timelineSlicer0123456789").status == "filter"
    gauge = rule_for("linearGauge9F2B3C")
    assert (gauge.widget, gauge.status) == ("counter", "approximated")
    assert "linearGauge9F2B3C" in gauge.note
    assert rule_for("tornadoChart8E1A").horizontal is True
    assert rule_for("sankeyDiagram12AB").status == "table_fallback"
    assert rule_for("globeMap7C").status == "table_fallback"
    assert rule_for("listSlicer").status == "filter"
    assert rule_for("rdlVisual").status == "unsupported"


# ── normalised-name collisions ─────────────────────────────────────────────

MARGIN_YAML = """version: 1.1
source: main.shop.margin
dimensions:
  - name: region
    expr: store.region
measures:
  - name: margin_actual
    expr: SUM(source.margin)
    comment: "PBI: Margin_Actual · dax#4"
"""


def margin_catalog():
    return [view_info("main.shop.ucm_margin", yaml.safe_load(MARGIN_YAML), MARGIN_YAML)]


def test_a_percentage_measure_is_not_matched_to_the_amount_it_normalises_to():
    m, why = match_visual(visual("v1", "card", ["Margin_%_Actual"]), margin_catalog())
    assert m is None
    assert "Margin_%_Actual" in why and "in no deployed metric view" in why


def test_the_amount_is_still_matched_by_its_own_power_bi_name():
    m, why = match_visual(visual("v1", "card", ["Margin_Actual"]), margin_catalog())
    assert why == "" and m.measures == ["margin_actual"] and m.notes == []


def test_a_measure_without_a_comment_is_refused_when_two_names_collide():
    yaml_text = """version: 1.1
source: main.shop.margin
measures:
  - name: margin_actual
    expr: SUM(source.margin)
  - name: margin_actual_pct
    expr: SUM(source.pct)
    comment: "PBI: Margin_%_Actual"
"""
    info = view_info("main.shop.ucm_m2", yaml.safe_load(yaml_text), yaml_text)
    assert info.measure("Margin Actual") == ""
    assert info.measure("Margin_%_Actual") == "margin_actual_pct"
    assert info.measure("Margin_Actual") == ""  # the Power BI name is not in the view
    assert info.collisions("Margin_Actual") == ["Margin_%_Actual"]


def test_a_model_answer_naming_a_colliding_measure_is_refused():
    answer = {"ucmv_view": ORDERS, "measures": ["net_sales"], "dimensions": []}
    m, why = check_answer(
        answer, visual("v1", "card", ["Net Sales % Change"]), catalog()
    )
    assert m is None and "another Power BI measure" in why
