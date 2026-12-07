"""Bookmarks and drill-through pages on the rebuilt dashboard, from a synthetic report."""

import base64
import json

from src.services.tools.dashboard_creator_utils.bookmarks import read_bookmarks
from src.services.tools.dashboard_creator_utils.build import build_dashboard
from src.services.tools.dashboard_creator_utils.features import (
    MAX_BOOKMARK_PAGES,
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
)


def _build(
    report=None, *, bookmarks=True, drillthrough=True, mode="metric_view", output=None
):
    output = output or mapper_output()
    tree = report_tree(report if report is not None else report_definition())
    return build_with_features(
        output["visual_mappings"],
        output["slicers"],
        dataset_mode=mode,
        features=Features(tree, bookmarks, drillthrough),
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


# ── drill-through -> detail page and filter ──────────────────────────────────


def test_a_drillthrough_page_gets_a_filter_on_its_field_and_no_link():
    dashboard, _, features = _build()
    drill = _by_name(features, "drillthrough")

    category = drill["Product[Category]"]
    assert (
        category["status"] == "filter_widget" and category["target"] == "Product detail"
    )
    assert "filter on 'category' added" in category["note"]
    assert "no link from the source visuals" in category["note"]
    assert "source visuals using the field: 1 on 'Sales'" in category["note"]
    detail = _page(dashboard, "Product detail")
    first = _widgets(detail)[0]
    assert (
        first["name"] == "f_Product_detail_category"
        and first["spec"]["widgetType"] == "filter-multi-select"
    )
    assert [q["query"]["datasetName"] for q in first["queries"]] == ["ds_ucm_orders"]
    assert detail["layout"][0]["position"]["y"] == 0  # above the page's widgets
    # nothing in the emitted JSON links a widget to a page
    assert "link" not in json.dumps(
        dashboard
    ).lower() and "parameters" not in json.dumps(dashboard)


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
            "drillthrough": {"filter_widget": 1, "unsupported": 1},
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
