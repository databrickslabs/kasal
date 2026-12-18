"""Read mode (``read_from_source_layer``) and the passes that give a view a source query: the
calendar rows (``calendar_rows``), the totals of an unrelated table (``disconnected_totals``), the
selection measures (``selection_measures``) and the dimension tables.

Before, read mode skipped the calendar rows ("the source layer replaces the source query") and the
totals (the measure became a cross-fact gap): the binding cleared every view's SQL. Now the query a
pass builds is kept for read mode with the source views in it (``source_template.py``).

The model is the calendar-and-totals one (``test_uc_metric_view_generator_calendar_totals``): a fact
``Shipments`` with a calendar ``Day`` and a store, and an unrelated ``Plan``. The source columns are
given as the reconciliation loop gives them (``source_columns_json``). The views' source and base
measures run on SQLite, with the source views created from the tables' queries.
"""

import json
import sqlite3
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.metric_view_utils.data_classes import MetricViewSpec
from src.services.tools.metric_view_utils.source_template import (
    render,
    wrap_fact_source,
)
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool
from tests.unit.services.tools.test_uc_metric_view_generator_calendar_totals import (
    MEASURES,
    MQUERY,
    RELATIONSHIPS,
    database,
)

READ_MODE = {"read_from_source_layer": True, "source_layer_materialized": False}
COLUMNS = {
    "Shipments": ["ship_id", "day", "store_id", "units"],
    "Store": ["store_id", "country"],
    "Day": ["day", "month"],
    "Plan": ["region", "planned"],
}


def _columns_json(columns: dict[str, list[str]]) -> str:
    return json.dumps(
        {k: [{"name": c, "type": "string"} for c in v] for k, v in columns.items()}
    )


def _run(
    measures, mquery, relationships, config, table, **options
) -> tuple[dict, dict]:
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(measures),
            mquery_json=json.dumps(mquery),
            relationships_json=json.dumps(relationships),
            config_json=json.dumps(config),
            catalog="cat",
            schema_name="out",
            use_llm_fallback=False,
            **options,
        )
    answer = json.loads(raw)
    return answer, yaml.safe_load(answer["yaml"][table])


def generate(read_mode: bool, **options) -> tuple[dict, dict, dict]:
    if read_mode:
        options.setdefault("source_columns_json", _columns_json(COLUMNS))
    answer, view = _run(
        MEASURES,
        MQUERY,
        RELATIONSHIPS,
        READ_MODE if read_mode else {},
        "Shipments",
        **options,
    )
    return answer, view, {m["name"]: m for m in view["measures"]}


def source_views(calendar_filter: str = "") -> sqlite3.Connection:
    """The test database with each table's source view, as the source layer creates it."""
    db = database()
    for entry in MQUERY:
        sql = entry["transpiled_sql"].replace("cat.sch.", "")
        if entry["table_name"] == "Day" and calendar_filter:
            sql = f"SELECT * FROM ({sql}) WHERE {calendar_filter}"
        db.execute(f"CREATE VIEW src_{entry['table_name'].lower()} AS {sql}")
    return db


def _day_join(view: dict) -> dict:
    """The join of the calendar ``Day``. Named ``day_table``: the view has the dimension
    ``day`` (the calendar's column), which would hide a join named ``day``
    (join_alias_collisions)."""
    return next(j for j in view["joins"] if j["source"].endswith(".src_day"))


def by_month(
    db: sqlite3.Connection, view: dict, measures: dict, names: list[str]
) -> dict:
    """Each base measure by month of the calendar, the way the view's join reads it."""
    source = view["source"].replace("cat.out.", "").replace("cat.sch.", "")
    if " " not in source:
        source = f"SELECT * FROM {source}"
    join = _day_join(view)
    alias = join["name"]
    exprs = ", ".join(measures[n]["expr"] for n in names)
    table = join["source"].split(".")[-1]
    sql = (
        f"SELECT {alias}.month, {exprs} FROM ({source}) source "
        f"LEFT JOIN {table} {alias} ON {join['on']} GROUP BY 1 ORDER BY 1"
    )
    return {row[0]: row[1:] for row in db.execute(sql)}


# ── calendar rows ────────────────────────────────────────────────────────


def test_read_mode_adds_the_calendar_rows_over_the_source_views():
    answer, view, _ = generate(True, calendar_rows="calendar")
    report = answer["limitations"]["calendar_rows"][0]
    assert report["status"] == "calendar rows added"
    assert "SELECT * FROM cat.out.src_shipments" in view["source"]
    assert "FROM cat.out.src_day _cr_cs" in view["source"]
    # Nothing in the source reads a raw table.
    assert "cat.sch." not in view["source"]
    join = _day_join(view)
    assert join["source"] == "cat.out.src_day"
    assert join["name"] == "day_table"
    assert "day" in {d["name"] for d in view["dimensions"]}
    assert join["on"] == "source._kasal_calendar_key = day_table.day"
    # The source views' real columns are known: the derived columns are not taken for gaps.
    assert "source_column_gaps" not in answer["limitations"]
    assert "kasal_fact_row" in {d["name"] for d in view["dimensions"]}


def test_read_mode_measures_are_the_ones_outside_read_mode():
    _, _, read = generate(True, calendar_rows="calendar")
    _, _, plain = generate(False, calendar_rows="calendar")
    assert {n: m["expr"] for n, m in read.items()} == {
        n: m["expr"] for n, m in plain.items()
    }


def test_read_mode_calendar_rows_give_every_month_of_the_calendars_source_view():
    _, view, measures = generate(True, calendar_rows="calendar")
    rows = by_month(source_views(), view, measures, ["units", "shipment_count"])
    assert rows == {"2024-01": (15, 2), "2024-02": (7, 1), "2024-03": (None, None)}


def test_the_calendar_keys_come_from_the_calendars_source_view_not_its_table():
    # The calendar's Power Query keeps the months before March: its view has no March, so the
    # calendar rows have none either (the raw table has March).
    _, view, measures = generate(True, calendar_rows="calendar")
    db = source_views(calendar_filter="month < '2024-03'")
    rows = by_month(db, view, measures, ["units", "shipment_count"])
    assert rows == {"2024-01": (15, 2), "2024-02": (7, 1)}


def test_read_mode_without_the_source_columns_adds_the_calendar_rows_too():
    answer, view, _ = generate(True, calendar_rows="calendar", source_columns_json=None)
    assert answer["limitations"]["calendar_rows"][0]["status"] == "calendar rows added"
    assert "SELECT * FROM cat.out.src_shipments" in view["source"]


@pytest.mark.parametrize("read_mode", [False, True])
def test_calendar_rows_keep_the_measures_of_a_fact_whose_columns_are_not_known(
    read_mode,
):
    # The defect: the dimension kasal_fact_row reads source._kasal_fact_row, which made the
    # writer check every measure's columns against that one column and drop them all: the view
    # was empty. A fact whose columns are not known is not checked, with the option or without.
    from tests.benchmark import offline

    definition = dict(offline.load_definition("sales_returns_sample"))
    if read_mode:
        definition["config_json"] = json.dumps(
            {**json.loads(definition.get("config_json") or "{}"), **READ_MODE}
        )
    names = {}
    for option in ("off", "calendar"):
        with patch.object(
            UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
        ):
            raw = UCMetricViewGeneratorTool()._run(
                **definition,
                catalog="cat",
                schema_name="out",
                use_llm_fallback=False,
                calendar_rows=option,
            )
        answer = json.loads(raw)
        view = yaml.safe_load(answer["yaml"]["Sales"]) or {}
        # The helpers of a prior-period window on calendar rows (calendar_row_offsets) aside.
        names[option] = {
            m["name"]
            for m in view.get("measures") or []
            if not m["name"].endswith(("_calendar_rows", "_fact_rows"))
        }
    assert names["off"] and names["calendar"] == names["off"]


# ── totals of an unrelated table ─────────────────────────────────────────


def test_read_mode_translates_a_total_over_the_unrelated_tables_source_view():
    answer, view, measures = generate(True)
    assert (
        measures["units_vs_plan"]["expr"]
        == "MEASURE(units) / NULLIF(MAX(source._kasal_total_plan_planned_sum), 0)"
    )
    assert view["source"].startswith(
        "SELECT _kt_src.*, (SELECT SUM(_kt_t.`planned`) FROM (\n"
        "SELECT * FROM cat.out.src_plan\n) _kt_t)"
    )
    assert answer["limitations"]["disconnected_totals"][0]["table"] == "Plan"
    db = source_views()
    source = view["source"].replace("cat.out.", "")
    assert db.execute(
        f"SELECT DISTINCT _kasal_total_plan_planned_sum FROM ({source})"
    ).fetchall() == [(44,)]


def test_read_mode_total_and_calendar_rows_together():
    _, view, measures = generate(True, calendar_rows="calendar")
    db = source_views()
    source = view["source"].replace("cat.out.", "")
    assert db.execute(
        f"SELECT DISTINCT _kasal_total_plan_planned_sum FROM ({source})"
    ).fetchall() == [(44,)]
    rows = by_month(db, view, measures, ["shipment_count"])
    assert set(rows) == {"2024-01", "2024-02", "2024-03"}


# ── the template ─────────────────────────────────────────────────────────


def _spec() -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key="F",
        source_table="cat.sch.f",
        view_name="f",
        comment="",
        joins=[{"name": "cal", "source": "cat.sch.cal"}],
        dimensions=[],
        measures=[],
        untranslatable=[],
        source_filter="x = 1",
    )


def _wrap_twice(spec: MetricViewSpec) -> None:
    wrap_fact_source(
        spec,
        lambda body, names: f"A({body}|{names.join('cal', 'cat.sch.cal')})",
        lambda s: s.source_sql or f"T({s.source_filter})",
    )
    wrap_fact_source(
        spec,
        lambda body, names: f"B({body}|{names.table('P', 'Q(p)')})",
        lambda s: s.source_sql or "never",
    )


def test_the_query_outside_read_mode_is_built_as_before():
    spec = _spec()
    _wrap_twice(spec)
    assert spec.source_sql == "B(A(T(x = 1)|cat.sch.cal)|Q(p))"
    assert spec.source_filter == ""


def test_the_template_reads_the_views_and_keeps_a_query_where_there_is_none():
    spec = _spec()
    _wrap_twice(spec)
    bound = render(
        spec, "cat.out.src_f", {"cal": "cat.out.src_cal"}, {"P": "cat.out.src_p"}
    )
    assert (
        bound
        == "B(A(SELECT * FROM cat.out.src_f|cat.out.src_cal)|SELECT * FROM cat.out.src_p)"
    )
    # P has no source view, the join was not bound: their text outside read mode.
    assert render(spec, "v", {}, {}) == "B(A(SELECT * FROM v|cat.sch.cal)|Q(p))"
    # A join whose source is a query goes in parentheses.
    assert "|(SELECT 1 AS k)" in render(spec, "v", {"cal": "SELECT 1 AS k"}, {})


# ── selection measures and dimension tables ─────────────────────────────


def _m(name: str, dax: str, home: str = "Sales") -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
    }


SELECTION_MEASURES = [
    _m("Revenue", "SUM(Sales[amount])"),
    _m("Units", "SUM(Sales[units])"),
    _m(
        "Picked Metric",
        'SWITCH(SELECTEDVALUE(Pick_Metric[Metric]), "Revenue", [Revenue], '
        '"Units", [Units], [Revenue])',
    ),
    _m("Picked Twice", "[Picked Metric] * 2"),
    _m("Seg Switch", "IF(ISFILTERED(Customers[segment]), [Units], [Revenue])"),
    _m("Scope Switch", "IF(ISINSCOPE(Customers[segment]), [Units], [Revenue])"),
]
SELECTION_MQUERY = [
    {
        "table_name": "Sales",
        "transpiled_sql": "SELECT order_id, cust_id, amount, units FROM cat.sch.sales",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Customers",
        "transpiled_sql": "SELECT cust_id, segment, nation FROM cat.sch.customers",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Pick_Metric",
        "transpiled_sql": "SELECT metric FROM cat.sch.pick_metric",
        "validation_passed": "Yes",
    },
]
SELECTION_RELATIONSHIPS = [
    {
        "from_table": "Sales",
        "from_column": "cust_id",
        "to_table": "Customers",
        "to_column": "cust_id",
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }
]
SELECTION_COLUMNS = {
    "Sales": ["order_id", "cust_id", "amount", "units"],
    # The view has a column the Power Query text does not show, and not ``nation``.
    "Customers": ["cust_id", "segment", "tier"],
    "Pick_Metric": ["metric"],
}


def _selection(read_mode: bool) -> tuple[dict, dict]:
    options = {}
    if read_mode:
        options["source_columns_json"] = _columns_json(SELECTION_COLUMNS)
    return _run(
        SELECTION_MEASURES,
        SELECTION_MQUERY,
        SELECTION_RELATIONSHIPS,
        READ_MODE if read_mode else {},
        "Sales",
        **options,
    )


@pytest.mark.parametrize("read_mode", [False, True])
def test_selection_measures_are_translated_in_both_modes(read_mode):
    answer, view = _selection(read_mode)
    measures = {m["name"]: m["expr"] for m in view["measures"]}
    assert measures["picked_metric"] == (
        "CASE pick_metric_metric WHEN 'Revenue' THEN SUM(source.amount) "
        "WHEN 'Units' THEN SUM(source.units) ELSE SUM(source.amount) END"
    )
    assert measures["picked_twice"] == "MEASURE(picked_metric) * 2"
    assert measures["seg_switch"].startswith(
        "CASE WHEN isfiltered_customers_segment = 1"
    )
    assert measures["scope_switch"].startswith(
        "CASE WHEN isinscope_customers_segment = 1"
    )
    assert {p["name"] for p in view["parameters"]} == {
        "pick_metric_metric",
        "isfiltered_customers_segment",
        "isinscope_customers_segment",
    }


def test_selection_measures_do_not_depend_on_the_mode():
    plain_answer, plain = _selection(False)
    read_answer, read = _selection(True)
    assert read["measures"] == plain["measures"]
    assert read["parameters"] == plain["parameters"]
    assert (
        read_answer["limitations"]["slicer_parameters"]
        == plain_answer["limitations"]["slicer_parameters"]
    )


def test_read_mode_dimension_tables_read_the_source_views_real_columns():
    _, view = _selection(True)
    dims = {d["name"]: d["expr"] for d in view["dimensions"]}
    assert dims["segment"] == "customers.segment"
    assert dims["tier"] == "customers.tier"
    assert "nation" not in dims  # in the Power Query text, not in the view
    _, plain = _selection(False)
    plain_dims = {d["name"]: d["expr"] for d in plain["dimensions"]}
    assert plain_dims["nation"] == "customers.nation"
