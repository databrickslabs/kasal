"""A synthetic report on the benchmark model ``synthetic_retail``, for the dashboard creator.

Made up for these tests: no real report, no customer data. It uses the tables, columns and
measures of ``tests/benchmark/models/synthetic_retail`` (Sales, Returns, Product, Store,
Calendar) and holds what the dashboard extras are about:

* three pages: ``Overview``, ``Products`` and the drill-through page ``Category detail``
  (drill-through on ``Product[category]``);
* slicers: region and year, and a custom slicer visual on the sales channel;
* bookmark ``Home market``: a slicer selection plus a page filter on ``Store[country]``, a
  column no visual shows. Both are choices of text values, so it becomes a page with
  pre-set filters;
* bookmark ``Recent years``: a comparison on the year, which a filter widget cannot hold, so
  it becomes a static filtered copy;
* bookmark ``Hide trend``: hides a group and sets no filter (a visibility toggle).

The pieces are the inputs of the dashboard pipeline: the report references (tool 78), the
deployed metric views (tool 86), the mapping a model would return (tool 94) and the report
definition (PBIR parts). The values of the bookmark filters are parameters, so the same
report can be laid over other data of the same shape.
"""

import base64
import json

from src.services.powerbi.visual_references import visual_reference

from .report_fixture import (
    _visual,
    bookmark,
    by_expr,
    column,
    comparison_filter,
    in_filter,
    slicer_state,
)

MODEL = "synthetic_retail"
CATALOG, SCHEMA = "main", "kasal_benchmark"
TITLE = "Retail overview"
#: A custom slicer visual: its type id is the visual's name and the id it was published under.
CUSTOM_SLICER = "ChicletSlicer1448559807354"

#: The metric views the generator deploys for the two facts: dimensions and measures by
#: name, with the source column or expression of each.
METRIC_VIEWS = {
    "Sales": {
        "source": "sales",
        "dimensions": {
            "order_date": "order_date",
            "year": "year",
            "category": "category",
            "product_name": "product_name",
            "region": "region",
            "country": "country",
            "channel": "channel",
        },
        "measures": {
            "sales_amount": "SUM(source.sales_amount)",
            "units_sold": "SUM(source.quantity)",
            "gross_margin": "SUM(source.sales_amount) - SUM(source.cost_amount)",
        },
    },
    "Returns": {
        "source": "returns",
        "dimensions": {
            "return_date": "return_date",
            "year": "year",
            "category": "category",
            "region": "region",
            "country": "country",
        },
        "measures": {
            "returned_units": "SUM(source.return_quantity)",
            "refund_amount": "SUM(source.refund_amount)",
        },
    },
}
#: Power BI measure -> metric view measure, for the measures the report shows.
MEASURES = {
    "Sales Amount": "sales_amount",
    "Units Sold": "units_sold",
    "Gross Margin": "gross_margin",
    "Returned Units": "returned_units",
}
TABLES = ("Sales", "Returns", "Product", "Store", "Calendar")

#: The ``format`` the generator writes on a measure (the YAML reference's shape), as the
#: translator derives it from the Power BI formatString: an integer with separators, a
#: currency with its symbol, an integer with separators on a count.
MEASURE_FORMATS = {
    "sales_amount": {"type": "number", "decimal_places": {"type": "max", "places": 0}},
    "units_sold": {"type": "number", "decimal_places": {"type": "exact", "places": 0}},
    "gross_margin": {
        "type": "currency",
        "currency_code": "EUR",
        "decimal_places": {"type": "exact", "places": 2},
    },
    "returned_units": {
        "type": "number",
        "decimal_places": {"type": "exact", "places": 0},
    },
}

#: Title objects the author set on visuals (PBIR shape). A visual not listed here has none.
#: ``v_sales_card`` shows an explicit title, ``v_region_bar`` has its title switched off.
TITLES = {
    "v_sales_card": {"text": "Total sales", "show": True},
    "v_region_bar": {"show": False},
}


def view_name(key, catalog=CATALOG, schema=SCHEMA):
    return f"{catalog}.{schema}.ucm_{key.lower()}"


def metric_view_yaml(key, source_table):
    """The metric view of one fact as YAML, on ``source_table`` (one row per fact row,
    with the dimension columns on it). Measures carry the ``format`` the generator writes."""
    spec = METRIC_VIEWS[key]
    lines = ["version: 1.1", f"source: {source_table}", "dimensions:"]
    for name, source_column in spec["dimensions"].items():
        lines += [f"  - name: {name}", f"    expr: source.{source_column}"]
    lines.append("measures:")
    for name, expression in spec["measures"].items():
        lines += [f"  - name: {name}", f"    expr: {expression}"]
        if name in MEASURE_FORMATS:
            lines.append(f"    format: {json.dumps(MEASURE_FORMATS[name])}")
    return "\n".join(lines) + "\n"


def _title_objects(title):
    """The PBIR ``title`` container object of a visual: properties as literal expressions."""
    props = {
        "show": {
            "expr": {"Literal": {"Value": "true" if title.get("show") else "false"}}
        }
    }
    if "text" in title:
        props["text"] = {"expr": {"Literal": {"Value": f"'{title['text']}'"}}}
    return {"title": [{"properties": props}]}


def ucmv_output(catalog=CATALOG, schema=SCHEMA):
    """What the metric view generator hands on: the YAML of each view and where it is."""
    return {
        "yaml": {
            key: metric_view_yaml(key, f"{catalog}.{schema}.{spec['source']}_flat")
            for key, spec in METRIC_VIEWS.items()
        },
        "deployment_results": {
            key: {"view_name": view_name(key, catalog, schema)} for key in METRIC_VIEWS
        },
    }


# ── the report ───────────────────────────────────────────────────────────────

# visual id, page, visual type, columns, Power BI measures, fact, group
_VISUALS = [
    ("v_title", "Overview", "textbox", [], [], "", ""),
    ("v_sales_card", "Overview", "card", [], ["Sales Amount"], "Sales", ""),
    (
        "v_region_bar",
        "Overview",
        "clusteredBarChart",
        ["Store.region"],
        ["Sales Amount"],
        "Sales",
        "",
    ),
    (
        "v_year_line",
        "Overview",
        "lineChart",
        ["Calendar.year"],
        ["Sales Amount", "Gross Margin"],
        "Sales",
        "g_trend",
    ),
    (
        "v_returns_col",
        "Overview",
        "columnChart",
        ["Product.category"],
        ["Returned Units"],
        "Returns",
        "",
    ),
    ("v_region_slicer", "Overview", "slicer", ["Store.region"], [], "", ""),
    ("v_channel_slicer", "Overview", CUSTOM_SLICER, ["Sales.channel"], [], "", ""),
    (
        "v_cat_pie",
        "Products",
        "pieChart",
        ["Product.category"],
        ["Sales Amount"],
        "Sales",
        "",
    ),
    (
        "v_cat_table",
        "Products",
        "tableEx",
        ["Product.category", "Product.product_name"],
        ["Sales Amount", "Units Sold"],
        "Sales",
        "",
    ),
    ("v_year_slicer", "Products", "slicer", ["Calendar.year"], [], "", ""),
    (
        "v_detail",
        "Category detail",
        "tableEx",
        ["Product.product_name", "Sales.channel"],
        ["Sales Amount", "Units Sold", "Gross Margin"],
        "Sales",
        "",
    ),
]
_PAGE_IDS = {
    "Overview": "p_overview",
    "Products": "p_products",
    "Category detail": "p_detail",
}


def _visual_config(vid):
    """The visual's config as the report carries it: its container objects, if it has any."""
    return (
        {"visual": {"visualContainerObjects": _title_objects(TITLES[vid])}}
        if vid in TITLES
        else {}
    )


def report_references():
    """The report as tool 78 lists it: every visual with its page, type, fields and title."""
    visuals = []
    for vid, page, visual_type, columns, measures, fact, _ in _VISUALS:
        reference = visual_reference(
            visual_id=vid,
            page_id=_PAGE_IDS[page],
            visual_type=visual_type,
            visual_name=vid,
            measures=measures,
            tables=sorted({c.split(".")[0] for c in columns} | ({fact} - {""})),
            columns=columns,
            config=_visual_config(vid),
        )
        visuals.append({**reference, "page_name": page})
    return {"pages": [{"page_name": page} for page in _PAGE_IDS], "visuals": visuals}


def model_reply(catalog=CATALOG, schema=SCHEMA):
    """The mapping a model returns for the visuals tool 94 asks about (text, as it comes)."""
    rows = []
    for vid, page, visual_type, columns, measures, fact, _ in _VISUALS:
        if not fact:
            continue
        rows.append(
            {
                "visual_id": vid,
                "page_name": page,
                "visual_type": visual_type,
                "chart_title": vid.removeprefix("v_").replace("_", " ").title(),
                "ucmv_view": view_name(fact, catalog, schema),
                "dimensions": [c.split(".")[1] for c in columns],
                "measures": [MEASURES[m] for m in measures],
                "sql": None,
            }
        )
    return json.dumps(rows)


def bookmarks(region="North", country="Germany", year=2025):
    return [
        bookmark(
            "bm_home",
            "Home market",
            "p_overview",
            section=by_expr(in_filter("Store", "country", f"'{country}'")),
            visuals={
                "v_region_slicer": slicer_state(
                    in_filter("Store", "region", f"'{region}'")
                )
            },
        ),
        bookmark(
            "bm_recent",
            "Recent years",
            "p_overview",
            section=by_expr(
                comparison_filter("Calendar", "year", 2, f"{year}L"), kind="Advanced"
            ),
        ),
        bookmark(
            "bm_hide",
            "Hide trend",
            "p_overview",
            groups={"g_trend": {"isHidden": True}},
        ),
    ]


def report_files(**values):
    """``{part path: content}`` of the report definition; ``values`` are the bookmark
    filter values (``region``, ``country``, ``year``)."""
    drill = {
        "name": "drill",
        "type": "Drillthrough",
        "parameters": [
            {
                "name": "p1",
                "boundFilter": "f1",
                "fieldExpr": column("Product", "category"),
            }
        ],
    }
    files = {
        "definition/pages/pages.json": {
            "pageOrder": list(_PAGE_IDS.values()),
            "activePageName": "p_overview",
        },
        "definition/bookmarks/bookmarks.json": {
            "items": [{"name": "bm_home"}, {"name": "bm_recent"}, {"name": "bm_hide"}]
        },
        "definition/pages/p_overview/visuals/g_trend/visual.json": {
            "name": "g_trend",
            "visualGroup": {"displayName": "Trend"},
        },
    }
    for title, page_id in _PAGE_IDS.items():
        page = {"name": page_id, "displayName": title}
        if page_id == "p_detail":
            page |= {"visibility": "HiddenInViewMode", "pageBinding": drill}
        files[f"definition/pages/{page_id}/page.json"] = page
    for vid, title, visual_type, _, _, _, group in _VISUALS:
        path = f"definition/pages/{_PAGE_IDS[title]}/visuals/{vid}/visual.json"
        raw = _visual(vid, visual_type, parent=group or None)
        if vid in TITLES:
            raw["visual"]["visualContainerObjects"] = _title_objects(TITLES[vid])
        files[path] = raw
    for raw in bookmarks(**values):
        files[f"definition/bookmarks/{raw['name']}.bookmark.json"] = raw
    return files


def report_definition(**values):
    """The definition as the ``getDefinition`` reply carries it (base64 parts)."""
    parts = [
        {
            "path": path,
            "payload": base64.b64encode(json.dumps(content).encode()).decode(),
            "payloadType": "InlineBase64",
        }
        for path, content in report_files(**values).items()
    ]
    return {"definition": {"parts": parts}}
