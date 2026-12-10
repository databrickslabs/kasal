"""The generator end to end on a made-up model, for the calendar rows (option ``calendar_rows``) and a
total over a table with no relationship (``disconnected_totals``).

The model: a fact ``Shipments`` with a calendar ``Day``, and a ``Plan`` table that has no
relationship. The views' source and base measures are run on SQLite (in memory) to check what each
month gives: SQLite has the ``FULL OUTER JOIN`` and the aggregate ``FILTER`` the source and the
measures use. The windows are the metric view's and are not run here.
"""

import json
import sqlite3
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool

MEASURES = [
    {
        "measure_name": "units",
        "original_name": "Units",
        "dax_expression": "SUM(Shipments[units])",
    },
    {
        "measure_name": "shipment_count",
        "original_name": "Shipment Count",
        "dax_expression": "COUNTROWS(Shipments)",
    },
    {
        "measure_name": "units_py",
        "original_name": "Units PY",
        "dax_expression": "CALCULATE([Units], SAMEPERIODLASTYEAR(Day[day]))",
    },
    {
        "measure_name": "unit_gap_pct",
        "original_name": "Unit Gap %",
        "dax_expression": "1 - DIVIDE([Units], [Units])",
    },
    {
        "measure_name": "units_vs_plan",
        "original_name": "Units vs Plan",
        "dax_expression": "DIVIDE([Units], SUM(Plan[planned]))",
    },
]
for _m in MEASURES:
    _m["proposed_allocation"] = "Shipments"
MQUERY = [
    {
        "table_name": "Shipments",
        "transpiled_sql": "SELECT ship_id, day, SUM(units) AS units FROM cat.sch.shipments GROUP BY ship_id, day",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Day",
        "transpiled_sql": "SELECT day, month FROM cat.sch.day",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Plan",
        "transpiled_sql": "SELECT region, SUM(planned) AS planned FROM cat.sch.plan GROUP BY region",
        "validation_passed": "Yes",
    },
]
RELATIONSHIPS = [
    {
        "from_table": "Shipments",
        "from_column": "day",
        "to_table": "Day",
        "to_column": "day",
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }
]


def generate(**options):
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(MEASURES),
            mquery_json=json.dumps(MQUERY),
            relationships_json=json.dumps(RELATIONSHIPS),
            config_json="{}",
            catalog="cat",
            schema_name="out",
            use_llm_fallback=False,
            **options,
        )
    answer = json.loads(raw)
    view = yaml.safe_load(answer["yaml"]["Shipments"])
    return answer, view, {m["name"]: m for m in view["measures"]}


def database() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE shipments (ship_id INT, day TEXT, units INT);
        CREATE TABLE day (day TEXT, month TEXT);
        CREATE TABLE plan (region TEXT, planned INT);
        INSERT INTO shipments VALUES (1, '2024-01-05', 10), (2, '2024-01-20', 5), (3, '2024-02-03', 7);
        INSERT INTO day VALUES ('2024-01-05', '2024-01'), ('2024-01-20', '2024-01'), ('2024-02-03', '2024-02'),
                               ('2024-02-10', '2024-02'), ('2024-03-01', '2024-03');
        INSERT INTO plan VALUES ('N', 30), ('S', 14);
        """)
    return db


def by_month(view: dict, measures: dict, names: list[str]) -> dict:
    """Each base measure by month of the calendar, the way the view's join reads it."""
    source = (
        view["source"]
        if isinstance(view["source"], str) and " " in view["source"]
        else f"SELECT * FROM {view['source']}"
    )
    source = source.replace("cat.sch.", "").replace("`", "")
    join = next(j for j in view["joins"] if j["source"].endswith(".day"))
    exprs = ", ".join(measures[n]["expr"] for n in names)
    sql = (
        f"SELECT {join['name']}.month, {exprs} FROM ({source}) source "
        f"LEFT JOIN day {join['name']} ON {join['on']} GROUP BY 1 ORDER BY 1"
    )
    return {row[0]: row[1:] for row in database().execute(sql)}


def test_option_off_keeps_the_fact_rows_only():
    _, view, measures = generate()
    assert "_kasal_fact_row" not in json.dumps(view)
    rows = by_month(view, measures, ["units", "shipment_count"])
    assert rows == {"2024-01": (15, 2), "2024-02": (7, 1)}


def test_calendar_rows_give_every_calendar_month_with_blank_base_measures():
    answer, view, measures = generate(calendar_rows="calendar")
    rows = by_month(view, measures, ["units", "shipment_count"])
    # March has no shipment: a row, with Units and the count blank (a count over no rows is blank
    # in DAX, not 0). January and February are what they were.
    assert rows == {"2024-01": (15, 2), "2024-02": (7, 1), "2024-03": (None, None)}
    # 1 - DIVIDE(blank, blank) is 1 in DAX.
    assert (
        measures["unit_gap_pct"]["expr"]
        == "(1 - COALESCE(MEASURE(units) / NULLIF(MEASURE(units), 0), 0))"
    )
    assert "stated difference: calendar rows" in measures["unit_gap_pct"]["comment"]
    # The prior year is the view's window, ordered by the calendar month the rows now cover.
    assert measures["units_py"]["window"][0]["offset"] == "-1 year"
    assert answer["limitations"]["calendar_rows"][0]["status"] == "calendar rows added"


def test_a_total_over_the_plan_table_is_one_number_in_every_month():
    answer, view, measures = generate(calendar_rows="calendar")
    ratio = measures["units_vs_plan"]
    assert (
        ratio["expr"]
        == "MEASURE(units) / NULLIF(MAX(source._kasal_total_plan_planned_sum), 0)"
    )
    assert "PBI: Units vs Plan" in ratio["comment"]
    source = view["source"].replace("cat.sch.", "").replace("`", "")
    totals = (
        database()
        .execute(f"SELECT DISTINCT _kasal_total_plan_planned_sum FROM ({source})")
        .fetchall()
    )
    assert totals == [(44,)]  # the grand total of Plan, on the calendar's rows too
    # The total's aggregate is not limited to the fact rows: it is the same in every group.
    rows = by_month(view, measures, ["shipment_count"])
    assert set(rows) == {"2024-01", "2024-02", "2024-03"}
    assert answer["limitations"]["disconnected_totals"][0]["table"] == "Plan"


def test_without_the_option_the_total_is_translated_too():
    _, view, measures = generate()
    assert (
        measures["units_vs_plan"]["expr"]
        == "MEASURE(units) / NULLIF(MAX(source._kasal_total_plan_planned_sum), 0)"
    )
    assert view["source"].startswith(
        "SELECT _kt_src.*, (SELECT SUM(_kt_t.`planned`) FROM ("
    )


@pytest.mark.parametrize("value", ["shifted", "yes"])
def test_an_unknown_calendar_rows_value_is_refused(value):
    # Refused as the other options are (static_ranks, what_if_values): not silently off.
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        with pytest.raises(
            ValueError, match="calendar_rows must be one of off, calendar"
        ):
            UCMetricViewGeneratorTool()._run(
                measures_json=json.dumps(MEASURES),
                mquery_json=json.dumps(MQUERY),
                calendar_rows=value,
            )
