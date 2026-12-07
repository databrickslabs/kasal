"""A small synthetic Power BI report (PBIR parts) and its mapper output, for the dashboard
extras: a bike shop with a sales page, a drill-through detail page, a tooltip page and one
bookmark of each kind. Made up for these tests; no real report."""

import base64
import json

ORDERS = "main.shop.ucm_orders"
RETURNS = "main.shop.ucm_returns"


def column(table, name):
    return {
        "Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": name}
    }


def aliased(alias, name):
    return {
        "Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": name}
    }


def lit(value):
    return {"Literal": {"Value": value}}


def in_filter(table, name, *values, alias="t"):
    """The filter a slicer selection or a basic filter stores."""
    condition = {
        "In": {
            "Expressions": [aliased(alias, name)],
            "Values": [[lit(v)] for v in values],
        }
    }
    return {
        "Version": 2,
        "From": [{"Name": alias, "Entity": table, "Type": 0}],
        "Where": [{"Condition": condition}],
    }


def comparison_filter(table, name, kind, value):
    condition = {
        "Comparison": {
            "ComparisonKind": kind,
            "Left": aliased("t", name),
            "Right": lit(value),
        }
    }
    return {
        "Version": 2,
        "From": [{"Name": "t", "Entity": table}],
        "Where": [{"Condition": condition}],
    }


def by_expr(*filters, kind="Categorical"):
    return {
        "byExpr": [
            {"name": f"f{i}", "type": kind, "filter": f} for i, f in enumerate(filters)
        ]
    }


def slicer_state(selection):
    """A slicer's state in a bookmark: its selection is a filter under ``objects.merge``."""
    general = [{"properties": {"filter": {"filter": selection}}}]
    return {
        "singleVisual": {
            "visualType": "slicer",
            "objects": {"merge": {"general": general}},
        }
    }


def bookmark(
    name,
    display,
    page="p_sales",
    *,
    report=None,
    section=None,
    visuals=None,
    groups=None,
    options=None,
):
    state = {"version": "1.3", "activeSection": page, "sections": {page: {}}}
    if report:
        state["filters"] = report
    if section:
        state["sections"][page]["filters"] = section
    if visuals:
        state["sections"][page]["visualContainers"] = visuals
    if groups:
        state["sections"][page]["visualContainerGroups"] = groups
    return {
        "name": name,
        "displayName": display,
        "explorationState": state,
        "options": options or {},
    }


def _visual(name, visual_type, parent=None):
    raw = {
        "name": name,
        "visual": {"visualType": visual_type, "query": {"queryState": {}}},
    }
    if parent:
        raw["parentGroupName"] = parent
    return raw


BOOKMARKS = [
    # a page filter every metric view on the page can take: a full page copy
    bookmark(
        "bm_year",
        "Since 2024",
        section=by_expr(
            comparison_filter("Calendar", "Year", 2, "2024L"), kind="Advanced"
        ),
    ),
    # slicer selection + page filter; the returns view has no region
    bookmark(
        "bm_west",
        "West since 2024",
        section=by_expr(
            comparison_filter("Calendar", "Year", 2, "2024L"), kind="Advanced"
        ),
        visuals={"v_slicer": slicer_state(in_filter("Store", "Region", "'West'"))},
    ),
    # only hides a group: a visibility toggle
    bookmark("bm_toggle", "Hide table", groups={"g_tables": {"isHidden": True}}),
    # report filter + spotlight + a hidden visual: a copy with losses
    bookmark(
        "bm_bikes",
        "Bikes focus",
        report=by_expr(in_filter("Product", "Category", "'Bikes'", "'E-Bikes'")),
        visuals={
            "v_card": {"singleVisual": {"display": {"mode": "spotlight"}}},
            "v_table": {"singleVisual": {"display": {"mode": "hidden"}}},
        },
    ),
    # Top N: a filter that cannot be translated, and nothing else
    bookmark(
        "bm_top",
        "Top 5 stores",
        section=by_expr(
            {
                "Version": 2,
                "From": [{"Name": "q", "Expression": {"Subquery": {}}}],
                "Where": [{}],
            },
            kind="TopN",
        ),
    ),
    bookmark("bm_layout", "Layout only", options={"suppressData": True}),
    bookmark(
        "bm_selected",
        "Selected visuals",
        section=by_expr(in_filter("Store", "Region", "'East'")),
        options={
            "applyOnlyToTargetVisuals": True,
            "targetVisualNames": ["v_bar", "v_card"],
        },
    ),
    # a filter on one visual only
    bookmark(
        "bm_visual",
        "Bars for North",
        visuals={
            "v_bar": {"filters": by_expr(in_filter("Store", "Region", "'North'"))}
        },
    ),
    # a filter on a column no metric view has
    bookmark(
        "bm_manager",
        "One manager",
        section=by_expr(in_filter("Store", "Manager", "'Kim'")),
    ),
    {"name": "bm_empty", "displayName": "No state"},
]

DRILL_BINDING = {
    "name": "drill",
    "type": "Drillthrough",
    "parameters": [
        {"name": "p1", "boundFilter": "f1", "fieldExpr": column("Product", "Category")},
        {
            "name": "p2",
            "boundFilter": "f2",
            "fieldExpr": {
                "Measure": {
                    "Expression": {"SourceRef": {"Entity": "Sales"}},
                    "Property": "Revenue",
                }
            },
        },
    ],
}


def report_files():
    """``{part path: content}`` of the report definition."""
    files = {
        "definition/pages/pages.json": {
            "pageOrder": ["p_sales", "p_detail", "p_tip"],
            "activePageName": "p_sales",
        },
        "definition/pages/p_sales/page.json": {
            "name": "p_sales",
            "displayName": "Sales",
        },
        "definition/pages/p_detail/page.json": {
            "name": "p_detail",
            "displayName": "Product detail",
            "visibility": "HiddenInViewMode",
            "pageBinding": DRILL_BINDING,
        },
        "definition/pages/p_tip/page.json": {
            "name": "p_tip",
            "displayName": "Tip",
            "type": "Tooltip",
        },
        "definition/bookmarks/bookmarks.json": {
            "items": [
                {
                    "name": "grp",
                    "displayName": "Views",
                    "children": ["bm_west", "bm_toggle"],
                }
            ]
        },
    }
    visuals = {
        "p_sales": [
            _visual("v_bar", "clusteredColumnChart"),
            _visual("v_card", "card"),
            _visual("v_slicer", "slicer"),
            _visual("v_table", "tableEx", parent="g_tables"),
            _visual("v_returns", "lineChart"),
            {"name": "g_tables", "visualGroup": {"displayName": "Tables"}},
        ],
        "p_detail": [_visual("v_detail", "tableEx")],
    }
    for page, items in visuals.items():
        for raw in items:
            files[f"definition/pages/{page}/visuals/{raw['name']}/visual.json"] = raw
    for raw in BOOKMARKS:
        files[f"definition/bookmarks/{raw['name']}.bookmark.json"] = raw
    return files


def report_definition():
    """The definition as the ``getDefinition`` reply carries it (base64 parts)."""
    parts = [
        {
            "path": path,
            "payload": base64.b64encode(json.dumps(content).encode()).decode(),
            "payloadType": "InlineBase64",
        }
        for path, content in report_files().items()
    ]
    return {"definition": {"parts": parts}}


def _mapping(vid, page, visual_type, dims, measures, view=ORDERS):
    return {
        "visual_id": vid,
        "page_name": page,
        "visual_type": visual_type,
        "chart_title": vid,
        "ucmv_view": view,
        "dimensions": list(dims),
        "measures": list(measures),
    }


def mapper_output():
    """What the PBI Visual-UCMV Mapper hands the dashboard creator for this report."""
    return {
        "visual_mappings": [
            _mapping(
                "v_bar",
                "Sales",
                "clusteredColumnChart",
                ["region", "year"],
                ["revenue"],
            ),
            _mapping("v_card", "Sales", "card", [], ["revenue"]),
            _mapping("v_table", "Sales", "tableEx", ["category"], ["revenue"]),
            _mapping(
                "v_returns",
                "Sales",
                "lineChart",
                ["year"],
                ["returned_units"],
                view=RETURNS,
            ),
            _mapping(
                "v_detail",
                "Product detail",
                "tableEx",
                ["category", "product"],
                ["revenue"],
            ),
        ],
        "slicers": [
            {
                "visual_id": "v_slicer",
                "page_name": "Sales",
                "visual_type": "slicer",
                "fields": [
                    {"column": "Store.Region", "dimension": "region", "views": [ORDERS]}
                ],
            }
        ],
        "skipped_visuals": [],
        "dashboard_title": "Bike shop",
        "catalog": "main",
        "schema_name": "shop",
    }
