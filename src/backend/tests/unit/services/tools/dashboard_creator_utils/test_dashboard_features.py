"""Bookmarks and drill-through pages on the rebuilt dashboard, from a synthetic report."""

import base64
import copy
import json

from src.services.tools.dashboard_creator_utils.bookmarks import read_bookmarks
from src.services.tools.dashboard_creator_utils.build import build_dashboard
from src.services.tools.dashboard_creator_utils.features import (
    FILTER_DEFAULTS,
    MAX_BOOKMARK_PAGES,
    STATIC_COPY,
    Features,
    build_with_features,
    feature_coverage,
)
from src.services.tools.dashboard_creator_utils.page_coverage import page_coverage
from src.services.tools.dashboard_creator_utils.pbir_report import (
    report_pages,
    report_tree,
)
from src.services.tools.metric_view_utils.sql_guard import is_read_only_select

from .report_fixture import (
    ORDERS,
    RETURNS,
    bookmark,
    by_expr,
    in_filter,
    mapper_output,
    report_definition,
    report_files,
    slicer_state,
)


def _build(
    report=None,
    *,
    bookmarks=True,
    drillthrough=True,
    mode="metric_view",
    output=None,
    bookmark_mode=STATIC_COPY,
):
    """The build with the static bookmark copies unless ``bookmark_mode`` says otherwise
    (the pre-set filter pages have their own tests below)."""
    output = output or mapper_output()
    tree = report_tree(report if report is not None else report_definition())
    return build_with_features(
        output["visual_mappings"],
        output["slicers"],
        dataset_mode=mode,
        features=Features(
            tree,
            bookmarks,
            drillthrough,
            bookmark_mode,
            output.get("view_dimensions") or {},
        ),
    )


def _page(dashboard, title):
    return next(p for p in dashboard["pages"] if p["displayName"] == title)


def _widgets(page):
    return [entry["widget"] for entry in page["layout"]]


def _queries(dashboard, page):
    datasets = {d["name"]: d for d in dashboard["datasets"]}
    return {
        w["name"]: datasets[w["queries"][0]["query"]["datasetName"]].get("query", "")
        for w in _widgets(page)
    }


def _by_name(features, kind):
    return {f["name"]: f for f in features if f["feature"] == kind}


# ── reading the report definition ────────────────────────────────────────────


def test_the_definition_is_read_from_every_accepted_shape():
    reply = report_definition()
    for raw in (
        reply,
        json.dumps(reply),
        reply["definition"],
        reply["definition"]["parts"],
        report_files(),
    ):
        assert report_pages(report_tree(raw)) == [
            ("p_sales", "Sales"),
            ("p_detail", "Product detail"),
        ]
    for nothing in (None, "", "not json", {"visual_mappings": []}, 3):
        assert not report_tree(nothing)


def test_bookmarks_are_read_in_the_reports_order_with_their_state():
    bookmarks = {b.name: b for b in read_bookmarks(report_tree(report_definition()))}

    assert list(bookmarks)[:2] == [
        "bm_west",
        "bm_toggle",
    ]  # the group in bookmarks.json first
    assert "bm_empty" not in bookmarks  # no exploration state
    west = bookmarks["bm_west"]
    assert west.page_id == "p_sales" and west.display_name == "West since 2024"
    assert [p.describe() for p in west.page_filters] == [
        "Calendar[Year] >= 2024",
        "Store[Region] IN ('West')",
    ]
    assert (
        bookmarks["bm_toggle"].hidden == {"g_tables", "v_table"}
        and not bookmarks["bm_toggle"].has_filters
    )
    assert bookmarks["bm_bikes"].notes == ["spotlight on a visual is not carried"]
    assert bookmarks["bm_bikes"].hidden == {"v_table"}
    assert bookmarks["bm_top"].untranslated == [
        "page TopN filter not applied: filter over a subquery"
    ]
    assert (
        bookmarks["bm_layout"].display_only
        and bookmarks["bm_selected"].selected_visuals == 2
    )
    assert list(bookmarks["bm_visual"].visual_filters) == ["v_bar"]


def test_a_legacy_report_json_is_converted_first():
    legacy = {
        "config": json.dumps(
            {
                "bookmarks": [
                    {"displayName": "Group", "children": [bookmark("bm_a", "A", "s1")]}
                ]
            }
        ),
        "sections": [
            {"name": "s1", "displayName": "First", "ordinal": 0, "visualContainers": []}
        ],
    }
    payload = base64.b64encode(json.dumps(legacy).encode()).decode()
    tree = report_tree({"parts": [{"path": "report.json", "payload": payload}]})

    assert report_pages(tree) == [("s1", "First")]
    assert [b.display_name for b in read_bookmarks(tree)] == ["A"]


# ── bookmark -> filters -> page copy ─────────────────────────────────────────


def test_a_bookmark_filter_every_view_takes_is_a_full_page_copy():
    dashboard, _, features = _build()
    since = _by_name(features, "bookmark")["Since 2024"]

    assert (
        since["status"] == "page_copy"
        and since["page"] == "Sales"
        and since["target"] == "Since 2024"
    )
    queries = _queries(dashboard, _page(dashboard, "Since 2024"))
    assert len(queries) == 4
    assert all(is_read_only_select(sql) for sql in queries.values())
    assert queries["w_bm9_v_bar_bar"] == (
        "SELECT `region`, `year`, MEASURE(`revenue`) AS `revenue` FROM `main`.`shop`.`ucm_orders` "
        "WHERE `year` >= 2024 GROUP BY ALL"
    )
    assert queries["w_bm9_v_card_counter"].endswith(
        "FROM `main`.`shop`.`ucm_orders` WHERE `year` >= 2024"
    )
    assert "`ucm_returns` WHERE `year` >= 2024" in queries["w_bm9_v_returns_line"]


def test_the_copys_widgets_reaggregate_their_own_grouped_dataset():
    dashboard, _, _ = _build()
    [bar] = [
        w
        for w in _widgets(_page(dashboard, "Since 2024"))
        if w["name"] == "w_bm9_v_bar_bar"
    ]
    fields = bar["queries"][0]["query"]["fields"]
    assert {"name": "revenue", "expression": "SUM(`revenue`)"} in fields
    # the original page still reads the metric view itself
    [original] = [
        w for w in _widgets(_page(dashboard, "Sales")) if w["name"] == "w_v_bar_bar"
    ]
    assert {"name": "revenue", "expression": "MEASURE(`revenue`)"} in original[
        "queries"
    ][0]["query"]["fields"]


def test_a_widget_whose_view_lacks_the_dimension_is_left_out_and_reported():
    dashboard, _, features = _build()
    west = _by_name(features, "bookmark")["West since 2024"]

    assert west["status"] == "partial"
    assert (
        "widget left out: its metric view has no known dimension for Store[Region]"
        in west["note"]
    )
    queries = _queries(dashboard, _page(dashboard, "West since 2024"))
    assert sorted(queries) == [
        "w_bm1_v_bar_bar",
        "w_bm1_v_card_counter",
        "w_bm1_v_table_table",
    ]
    assert all(
        "WHERE `year` >= 2024 AND `region` IN ('West')" in sql
        for sql in queries.values()
    )


def test_hidden_visuals_are_left_out_and_spotlight_is_reported():
    dashboard, _, features = _build()
    bikes = _by_name(features, "bookmark")["Bikes focus"]

    assert bikes["status"] == "partial"
    assert "1 visual(s) the bookmark hides are left out of the copy" in bikes["note"]
    assert "spotlight on a visual is not carried" in bikes["note"]
    queries = _queries(dashboard, _page(dashboard, "Bikes focus"))
    assert sorted(queries) == ["w_bm3_v_bar_bar", "w_bm3_v_card_counter"]
    assert all(
        "WHERE `category` IN ('Bikes', 'E-Bikes')" in sql for sql in queries.values()
    )


def test_a_visual_level_filter_applies_to_that_widget_only():
    dashboard, _, features = _build()
    assert _by_name(features, "bookmark")["Bars for North"]["status"] == "page_copy"
    queries = _queries(dashboard, _page(dashboard, "Bars for North"))
    filtered = {name: sql for name, sql in queries.items() if sql}
    assert (
        list(filtered) == ["w_bm8_v_bar_bar"]
        and "WHERE `region` IN ('North')" in filtered["w_bm8_v_bar_bar"]
    )
    assert (
        len(queries) == 4
    )  # the others read the metric view, unfiltered as in Power BI


def test_unmappable_bookmarks_get_a_reason_and_no_page():
    dashboard, _, features = _build()
    bookmarks = _by_name(features, "bookmark")
    titles = [p["displayName"] for p in dashboard["pages"]]

    expected = {
        "Hide table": (
            "unsupported",
            "visibility toggle: hides 2 visual(s) or group(s)",
        ),
        "Layout only": ("unsupported", "display-only bookmark"),
        "Selected visuals": ("unsupported", "applies to 2 selected visual(s) only"),
        "Top 5 stores": (
            "unmapped",
            "page TopN filter not applied: filter over a subquery",
        ),
        "One manager": ("unmapped", "no known dimension for Store[Manager]"),
    }
    for name, (status, reason) in expected.items():
        assert bookmarks[name]["status"] == status, name
        assert reason in bookmarks[name]["note"], name
        assert bookmarks[name]["target"] == "" and name not in titles
    assert len(bookmarks) == 9


def test_a_bookmark_on_a_page_without_mapped_visuals_or_unknown_page():
    files = {
        "definition/pages/p_other/page.json": {
            "name": "p_other",
            "displayName": "Other",
        },
        "definition/bookmarks/a.bookmark.json": bookmark(
            "a",
            "On other",
            "p_other",
            section=by_expr(in_filter("Store", "Region", "'West'")),
        ),
        "definition/bookmarks/b.bookmark.json": bookmark(
            "b",
            "On nothing",
            "p_gone",
            section=by_expr(in_filter("Store", "Region", "'West'")),
        ),
    }
    _, _, features = _build(files)
    bookmarks = _by_name(features, "bookmark")
    assert (
        bookmarks["On other"]["note"]
        == "its page 'Other' has no visual mapped to a metric view"
    )
    assert (
        bookmarks["On nothing"]["note"]
        == "the bookmark's page is not in the report definition"
    )


def test_a_filter_value_the_read_only_guard_refuses_leaves_the_widget_out():
    files = {
        "definition/pages/p_sales/page.json": {
            "name": "p_sales",
            "displayName": "Sales",
        },
        "definition/bookmarks/a.bookmark.json": bookmark(
            "a",
            "Odd value",
            section=by_expr(in_filter("Store", "Region", "'x; DROP TABLE t'")),
        ),
    }
    dashboard, _, features = _build(files)
    [odd] = features
    assert (
        odd["status"] == "unmapped" and "refused by the read-only check" in odd["note"]
    )
    assert [p["displayName"] for p in dashboard["pages"]] == ["Sales", "Product detail"]


def test_page_names_stay_unique_and_bookmark_pages_are_capped():
    files = {
        "definition/pages/p_sales/page.json": {
            "name": "p_sales",
            "displayName": "Sales",
        }
    }
    for i in range(MAX_BOOKMARK_PAGES + 2):
        files[f"definition/bookmarks/b{i:02}.bookmark.json"] = bookmark(
            f"b{i:02}", "Sales", section=by_expr(in_filter("Store", "Region", "'West'"))
        )
    dashboard, _, features = _build(files)

    names = [p["name"] for p in dashboard["pages"]]
    titles = [p["displayName"] for p in dashboard["pages"]]
    assert (
        len(set(names)) == len(names) == MAX_BOOKMARK_PAGES + 2
    )  # two report pages + the copies
    assert titles.count("Sales") == 1 and "Sales (Sales bookmark)" in titles
    assert [f["status"] for f in features].count("skipped") == 2


def test_bookmarks_can_be_switched_off():
    dashboard, _, features = _build(bookmarks=False)
    assert _by_name(features, "bookmark") == {}
    assert [p["displayName"] for p in dashboard["pages"]] == ["Sales", "Product detail"]


# ── bookmark -> page with pre-set filters ────────────────────────────────────


def _one_bookmark(raw):
    files = {
        path: content
        for path, content in report_files().items()
        if "/bookmarks/" not in path
    }
    files[f"definition/bookmarks/{raw['name']}.bookmark.json"] = raw
    return files


def test_a_bookmark_of_value_selections_becomes_a_page_with_preset_filters():
    raw = bookmark(
        "bm_w",
        "West bikes",
        section=by_expr(in_filter("Product", "Category", "'Bikes'", "'E-Bikes'")),
        visuals={"v_slicer": slicer_state(in_filter("Store", "Region", "'West'"))},
    )
    dashboard, _, features = _build(_one_bookmark(raw), bookmark_mode=FILTER_DEFAULTS)

    [entry] = _by_name(features, "bookmark").values()
    # the returns view has neither column, so its widget is left out of the copy
    assert (
        entry["status"] == "partial" and "interactive copy of 'Sales'" in entry["note"]
    )
    page = _page(dashboard, "West bikes")
    category, region, *widgets = _widgets(page)
    assert (
        category["spec"]["widgetType"]
        == region["spec"]["widgetType"]
        == ("filter-multi-select")
    )
    assert category["spec"]["selection"] == {
        "defaultSelection": {
            "values": {
                "dataType": "STRING",
                "values": [{"value": "Bikes"}, {"value": "E-Bikes"}],
            }
        }
    }
    assert region["name"] == "f_bm1_Region"
    assert region["spec"]["selection"]["defaultSelection"]["values"]["values"] == [
        {"value": "West"}
    ]
    assert region["spec"]["encodings"]["fields"] == [
        {
            "fieldName": "region",
            "displayName": "Region",
            "queryName": "f_bm1_Region_ds_ucm_orders",
        }
    ]
    # the slicer the bookmark sets is the pre-set filter: it is not there twice
    assert [w["name"] for w in widgets] == [
        "w_bm1_v_bar_bar",
        "w_bm1_v_card_counter",
        "w_bm1_v_table_table",
    ]
    # the widgets read the metric view itself, so the filters act on them
    assert set(_queries(dashboard, page).values()) == {""}
    assert not [d for d in dashboard["datasets"] if "query" in d]
    names = [w["name"] for p in dashboard["pages"] for w in _widgets(p)]
    assert len(set(names)) == len(names)


def test_a_filter_a_widget_cannot_hold_falls_back_to_the_static_copy():
    # 'West since 2024': a slicer selection and a comparison on the year
    dashboard, _, features = _build(bookmark_mode=FILTER_DEFAULTS)
    bookmarks = _by_name(features, "bookmark")
    assert "fixed in its datasets" in bookmarks["West since 2024"]["note"]
    page = _page(dashboard, "West since 2024")
    assert all(" WHERE " in q for q in _queries(dashboard, page).values())
    # a filter on one visual cannot be a page filter either
    assert "fixed in its datasets" in bookmarks["Bars for North"]["note"]
    # a selection of values alone is pre-set (one visual hidden, spotlight: partial)
    assert "interactive copy" in bookmarks["Bikes focus"]["note"]


def test_two_filters_on_one_column_and_the_sql_mode_keep_the_static_copy():
    raw = bookmark(
        "bm_two",
        "Two regions",
        report=by_expr(in_filter("Store", "Region", "'West'", "'East'")),
        section=by_expr(in_filter("Store", "Region", "'West'")),
    )
    _, _, features = _build(_one_bookmark(raw), bookmark_mode=FILTER_DEFAULTS)
    assert "fixed in its datasets" in features[-1]["note"]

    raw = bookmark(
        "bm_w", "West", section=by_expr(in_filter("Store", "Region", "'West'"))
    )
    _, _, features = _build(
        _one_bookmark(raw), bookmark_mode=FILTER_DEFAULTS, mode="sql"
    )
    assert "fixed in its datasets" in features[-1]["note"]


def test_a_filter_on_a_column_no_visual_shows_resolves_with_the_views_dimensions():
    # Store[Manager] is on no visual: without the view's dimension list it is lost
    _, _, features = _build()
    assert _by_name(features, "bookmark")["One manager"]["status"] == "unmapped"

    output = mapper_output()
    output["view_dimensions"] = {ORDERS: ["region", "year", "category", "manager"]}
    dashboard, _, features = _build(output=output)
    manager = _by_name(features, "bookmark")["One manager"]
    assert manager["status"] == "partial"  # the returns view has no manager
    queries = _queries(dashboard, _page(dashboard, "One manager"))
    assert len(queries) == 3 and all(
        "WHERE `manager` IN ('Kim')" in q for q in queries.values()
    )

    dashboard, _, features = _build(output=output, bookmark_mode=FILTER_DEFAULTS)
    preset = _widgets(_page(dashboard, "One manager"))[0]
    assert preset["queries"][0]["query"]["fields"] == [
        {"name": "manager", "expression": "`manager`"}
    ]


# ── drill-through -> detail page and filter ──────────────────────────────────


def test_a_drillthrough_page_is_a_drill_target_with_a_filter_on_its_field():
    dashboard, _, features = _build()
    drill = _by_name(features, "drillthrough")

    category = drill["Product[Category]"]
    assert (
        category["status"] == "drill_through" and category["target"] == "Product detail"
    )
    assert "filter on 'category' added" in category["note"]
    # the table on 'Sales' reads the same metric view and shows the field
    assert "readers drill from 1 on 'Sales'" in category["note"]
    assert "'Drill to'" in category["note"]
    # the filter's identifier in a published dashboard URL: <page name>~<widget name>
    assert (
        category["url_parameter"] == "f_page_Product_detail~f_Product_detail_category"
    )
    detail = _page(dashboard, "Product detail")
    first = _widgets(detail)[0]
    assert (
        first["name"] == "f_Product_detail_category"
        and first["spec"]["widgetType"] == "filter-multi-select"
    )
    assert [q["query"]["datasetName"] for q in first["queries"]] == ["ds_ucm_orders"]
    assert detail["layout"][0]["position"]["y"] == 0  # above the page's widgets
    # drill-through needs no link object: nothing in the JSON links a widget to a page
    assert "link" not in json.dumps(
        dashboard
    ).lower() and "parameters" not in json.dumps(dashboard)


def test_a_drill_field_no_other_page_can_pass_is_a_filter_only():
    # a counter does not drill, and a chart on another metric view does not fill the filter
    output = mapper_output()
    for m in output["visual_mappings"]:
        if m["visual_id"] == "v_table":
            m["visual_type"] = "card"
    _, _, features = _build(output=output, bookmarks=False)
    category = _by_name(features, "drillthrough")["Product[Category]"]
    assert category["status"] == "filter_widget"
    assert "no visual on another page can drill to it" in category["note"]


def test_a_drill_through_on_a_date_field_says_what_the_source_chart_lacks():
    files = copy.deepcopy(report_files())
    binding = files["definition/pages/p_detail/page.json"]["pageBinding"]
    binding["parameters"][0]["fieldExpr"]["Column"]["Property"] = "Order Date"
    output = mapper_output()
    for m in output["visual_mappings"]:
        if m["visual_id"] in ("v_table", "v_detail"):
            m["dimensions"] = ["order_date"]
    _, _, features = _build(files, output=output, bookmarks=False)
    drill = _by_name(features, "drillthrough")["Product[Order Date]"]
    assert drill["status"] == "drill_through"
    assert "date transformation" in drill["note"]


def test_a_measure_drillthrough_field_is_unsupported():
    _, _, features = _build()
    measure = _by_name(features, "drillthrough")["Sales[Revenue]"]
    assert measure["status"] == "unsupported" and "measure" in measure["note"]


def test_drillthrough_reasons_when_no_filter_can_be_built():
    output = mapper_output()
    output["visual_mappings"] = [
        m for m in output["visual_mappings"] if m["page_name"] != "Product detail"
    ]
    _, _, features = _build(output=output, bookmarks=False)
    assert _by_name(features, "drillthrough")["Product[Category]"]["note"] == (
        "the detail page has no visual mapped to a metric view"
    )

    _, _, features = _build(mode="sql", bookmarks=False)
    assert (
        _by_name(features, "drillthrough")["Product[Category]"]["note"]
        == "a filter widget needs metric-view datasets"
    )

    output = mapper_output()
    for m in output["visual_mappings"]:
        m["dimensions"] = [d for d in m["dimensions"] if d != "category"]
    _, _, features = _build(output=output, bookmarks=False)
    assert (
        _by_name(features, "drillthrough")["Product[Category]"]["status"] == "unmapped"
    )


def test_a_slicer_on_the_drillthrough_field_is_not_doubled():
    output = mapper_output()
    output["slicers"].append(
        {
            "visual_id": "v_cat",
            "page_name": "Product detail",
            "visual_type": "slicer",
            "fields": [
                {
                    "column": "Product.Category",
                    "dimension": "category",
                    "views": [ORDERS],
                }
            ],
        }
    )
    dashboard, _, features = _build(output=output, bookmarks=False)
    filters = [
        w
        for w in _widgets(_page(dashboard, "Product detail"))
        if w["name"].startswith("f_")
    ]
    assert len(filters) == 1
    assert (
        "already on the page (from a slicer)"
        in _by_name(features, "drillthrough")["Product[Category]"]["note"]
    )


def test_drillthrough_can_be_switched_off():
    dashboard, _, features = _build(drillthrough=False)
    assert _by_name(features, "drillthrough") == {}
    assert not [
        w
        for w in _widgets(_page(dashboard, "Product detail"))
        if w["name"].startswith("f_")
    ]


# ── the whole dashboard, offline ─────────────────────────────────────────────


def test_end_to_end_dashboard_from_a_report_with_a_bookmark_and_a_drillthrough_page():
    output = mapper_output()
    dashboard, outcomes, features = _build()

    # pages: the two report pages, then one copy per buildable bookmark
    assert [p["displayName"] for p in dashboard["pages"]] == [
        "Sales",
        "Product detail",
        "West since 2024",
        "Bikes focus",
        "Bars for North",
        "Since 2024",
    ]
    # widget list of the report pages
    assert [w["name"] for w in _widgets(_page(dashboard, "Sales"))] == [
        "f_Sales_region",
        "w_v_bar_bar",
        "w_v_card_counter",
        "w_v_table_table",
        "w_v_returns_line",
    ]
    assert [w["name"] for w in _widgets(_page(dashboard, "Product detail"))] == [
        "f_Product_detail_category",
        "w_v_detail_table",
    ]
    # filters: the slicer and the drill-through field, each bound to the orders view
    filters = [
        w
        for p in dashboard["pages"]
        for w in _widgets(p)
        if w["spec"]["widgetType"].startswith("filter")
    ]
    assert [
        (w["name"], w["spec"]["encodings"]["fields"][0]["fieldName"]) for w in filters
    ] == [
        ("f_Sales_region", "region"),
        ("f_Product_detail_category", "category"),
    ]
    # datasets: the two metric views, then one filtered SQL dataset per copied widget
    assets = [d["asset_name"] for d in dashboard["datasets"] if "asset_name" in d]
    queries = [d["query"] for d in dashboard["datasets"] if "query" in d]
    assert assets == [ORDERS, RETURNS]
    assert len(queries) == 3 + 2 + 1 + 4 and all(
        is_read_only_select(q) and " WHERE " in q for q in queries
    )
    names = [d["name"] for d in dashboard["datasets"]]
    assert len(set(names)) == len(names)
    # the per-visual outcomes are those of the plain build: features add none
    plain, plain_outcomes = build_dashboard(
        output["visual_mappings"], output["slicers"]
    )
    assert outcomes == plain_outcomes
    assert [p["displayName"] for p in plain["pages"]] == ["Sales", "Product detail"]
    # coverage entries
    assert feature_coverage(features) == {
        "total": 11,
        "by_feature": {
            "bookmark": {"page_copy": 2, "partial": 2, "unmapped": 2, "unsupported": 3},
            "drillthrough": {"drill_through": 1, "unsupported": 1},
        },
    }
    rows = {row["page"]: row for row in page_coverage(outcomes, features)}
    assert rows["Sales"]["visuals"] == 5 and rows["Sales"]["migrated_pct"] == 100.0
    assert len(rows["Sales"]["features"]) == 9
    assert [f["feature"] for f in rows["Product detail"]["features"]] == [
        "drillthrough",
        "drillthrough",
    ]


def test_without_a_report_definition_the_build_is_unchanged():
    output = mapper_output()
    plain = build_dashboard(output["visual_mappings"], output["slicers"])
    assert _build({})[:2] == plain and _build({})[2] == []
    assert (
        build_with_features(output["visual_mappings"], output["slicers"])[:2] == plain
    )
