"""Option ``multi_fact_views``: a dimension with a view of its own still conforms the facts.

A calendar gets a view when measures are homed on it. Read as a fact, it "shared no conformed
dimension" with the facts it filters, and every measure that read it was refused. The made-up
model (``multi_fact_calendar_model``) has three facts on a shared calendar and company, a
calendar with measures of its own, and wrapper measures of the shapes a report files on the
date table: a sum over three facts, a ``SWITCH`` over measures of several facts with a
selector, prior-year branches. Stock relates to nothing the others do.
"""

from __future__ import annotations

import re
import sqlite3
from collections import defaultdict
from typing import Any

import pytest
import yaml

from src.services.tools.metric_view_utils.multi_fact_builder import (
    _same_table_other_key,
)
from src.services.tools.metric_view_utils.multi_fact_dimensions import (
    date_tables,
    one_side_tables,
)
from src.services.tools.metric_view_utils.prior_year import MARK
from tests.unit.services.tools.metric_view_utils import (
    multi_fact_calendar_model as model,
)

VIEW = "multi_fact_returns_sales_targets"
ON = {"multi_fact_views": "conformed"}
_WRAPPERS = (
    "Net Sales",
    "Total Activity",
    "KPI Value",
    "Net Sales PY",
    "KPI PY",
    "Net Sales per Month",
    "Return Rate",
)


@pytest.fixture(scope="module")
def answer_on() -> dict[str, Any]:
    return model.generate(ON)


@pytest.fixture(scope="module")
def answer_off() -> dict[str, Any]:
    return model.generate({})


@pytest.fixture(scope="module")
def view(answer_on: dict[str, Any]) -> dict[str, Any]:
    return yaml.safe_load(answer_on["yaml"][VIEW])


def _measures(view: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m["name"]: m for m in view["measures"]}


def _rows(answer: dict[str, Any], key: str) -> dict[str, dict[str, Any]]:
    return {r["original_name"]: r for r in answer["resolved_measures_by_table"][key]}


# ── The grouping ──────────────────────────────────────────────────────────


def test_the_calendar_is_a_dimension_not_a_fact(answer_on: dict[str, Any]) -> None:
    info = answer_on["limitations"]["multi_fact_views"]
    assert set(info["views"]) == {VIEW}
    assert info["views"][VIEW]["facts"] == ["Returns", "Sales", "Targets"]
    assert info["dimensions"] == {
        "Calendar": "a date table (time intelligence reads it)"
    }


def test_the_calendar_keeps_its_own_view(
    answer_on: dict[str, Any], answer_off: dict[str, Any]
) -> None:
    for key in ("Calendar", "Daily", "Sales", "Returns", "Targets"):
        assert answer_on["yaml"][key] == answer_off["yaml"][key], key
    calendar = _measures(yaml.safe_load(answer_on["yaml"]["Calendar"]))
    assert calendar["calendar_days"]["expr"] == "COUNT(*)"


def test_the_cross_fact_measures_translate(answer_on: dict[str, Any]) -> None:
    info = answer_on["limitations"]["multi_fact_views"]["views"][VIEW]
    assert set(_WRAPPERS) <= set(info["measures"])
    # The one whose daily filter calls TODAY() is no constant (see below).
    assert set(info["untranslated"]) == {"Net Sales per Day To Date"}
    rows = _rows(answer_on, VIEW)
    for name in _WRAPPERS:
        assert rows[name]["sql_expr"], name


def test_measures_homed_on_the_calendar_move_to_the_facts_view(
    answer_on: dict[str, Any],
) -> None:
    """They read facts, so they are the facts' measures: the combined view has them, the
    calendar's view still lists them as untranslated with its own reason."""
    calendar = {r["original_name"] for r in _rows(answer_on, "Calendar").values()}
    assert not calendar & {"Net Sales", "Total Activity", "KPI Value"}
    assert {"Net Sales", "Total Activity", "KPI Value"} <= set(_rows(answer_on, VIEW))


def test_facts_that_share_nothing_are_still_refused(answer_on: dict[str, Any]) -> None:
    refused = answer_on["limitations"]["multi_fact_views"]["refused"]
    assert set(refused) == {"Stock per Sale"}
    assert "the facts it reads (Sales, Stock) share no conformed dimension" in (
        refused["Stock per Sale"]
    )


def test_a_fact_with_no_join_is_named_in_the_reason() -> None:
    """Stock relates to Warehouse, but Warehouse has no query, so Stock's view joins nothing."""
    measures = [m for m in model.MEASURES if m[0] in ("Sales Amount", "Stock Qty")]
    measures.append(("Stock per Sale", "DIVIDE([Stock Qty], [Sales Amount])", "Sales"))
    sql = {k: v for k, v in model.SQL.items() if k != "Warehouse"}
    answer = model.multi_fact_model.generate(
        {**ON, "disconnected_totals": False},
        schema=model.SCHEMA_NAME,
        measures_in=measures,
        sql=sql,
        relationships=model.RELATIONSHIPS,
    )
    reason = answer["limitations"]["multi_fact_views"]["refused"]["Stock per Sale"]
    assert reason.endswith("; Stock joins no dimension table")


# ── A table related to nothing: neither fact nor dimension ────────────────


def test_the_daily_calendar_is_neither_fact_nor_dimension(
    answer_on: dict[str, Any],
) -> None:
    info = answer_on["limitations"]["multi_fact_views"]
    assert info["disconnected"] == ["Daily"]
    assert "Daily" not in info["dimensions"]
    assert info["views"][VIEW]["facts"] == ["Returns", "Sales", "Targets"]
    for name in ("Net Sales per Day", "Activity x Latest Month", "Days In Calendar"):
        assert name in info["views"][VIEW]["measures"], name


def test_its_aggregates_are_totals_of_the_union(
    view: dict[str, Any], answer_on: dict[str, Any]
) -> None:
    source = view["source"]
    # The union is wrapped once: each total is one column, on every arm's rows.
    assert len(re.findall(r"AS _kasal_total_daily_rows_countrows\b", source)) == 1
    assert "(SELECT NULLIF(COUNT(*), 0) FROM (" in source
    assert "SELECT day, month, date_flag FROM main.mf_cal.daily" in source
    m = _measures(view)
    # No fact tag: MAX over any rows is the total.
    assert (
        m["days_in_calendar"]["expr"] == "MAX(source._kasal_total_daily_rows_countrows)"
    )
    assert m["latest_daily_month"]["expr"] == "MAX(source._kasal_total_daily_month_max)"
    assert "MEASURE(days_in_calendar)" in m["net_sales_per_day"]["expr"]
    # Exact by DAX semantics: no stated difference.
    rows = _rows(answer_on, VIEW)
    for name in ("Days In Calendar", "Latest Daily Month", "Net Sales per Day"):
        assert rows[name]["stated_difference"] == "", name


def test_a_filter_on_the_tables_own_columns_is_a_filtered_total(
    view: dict[str, Any], answer_on: dict[str, Any]
) -> None:
    info = answer_on["limitations"]["multi_fact_views"]["views"][VIEW]
    for name in (
        "Net Sales per January Day",
        "Current Month",
        "Net Sales x Current Month",
        "Net Sales per Flagged Day",
    ):
        assert name in info["measures"], name
    m = _measures(view)
    assert re.fullmatch(
        r"MAX\(source\._kasal_total_daily_month_max_f\w{8}\)",
        m["current_month"]["expr"],
    )
    # DAX text comparison: no regard to case, never NULL, no implicit cast.
    assert (
        "WHERE COALESCE(LOWER(CAST(_kt_t.`date_flag` AS STRING)) = 'current date', FALSE)"
        in view["source"]
    )
    rows = _rows(answer_on, VIEW)
    assert rows["Net Sales x Current Month"]["stated_difference"] == ""


def test_a_filter_that_depends_on_the_query_is_refused(
    answer_on: dict[str, Any],
) -> None:
    info = answer_on["limitations"]["multi_fact_views"]["views"][VIEW]
    reason = info["untranslated"]["Net Sales per Day To Date"]
    assert "the total over Daily is not a constant: its filter calls TODAY()" in reason
    single = answer_on["limitations"]["disconnected_totals_refused"]
    assert "calls TODAY()" in single["Sales per Day To Date"]


def test_a_filtered_total_on_a_single_facts_view(answer_on: dict[str, Any]) -> None:
    sales = yaml.safe_load(answer_on["yaml"]["Sales"])
    m = _measures(sales)
    assert "MAX(source._kasal_total_daily_month_max_f" in (
        m["sales_per_current_month"]["expr"]
    )
    assert (
        "_kt_t WHERE COALESCE(LOWER(CAST(_kt_t.`date_flag` AS STRING))"
        in sales["source"]
    )
    expected = sum(r[2] for r in model.ROWS["sales"]) / 3
    assert _query(sales, "sales_per_current_month", [])[()] == pytest.approx(expected)


def test_read_mode_reads_the_totals_from_the_source_view() -> None:
    answer = model.generate({**ON, "read_from_source_layer": True})
    source = yaml.safe_load(answer["yaml"][VIEW])["source"]
    assert "SELECT * FROM main.mf_cal.src_daily" in source
    # Sales' own view reads a query now (its own total); its arm reads that query.
    assert "main.mf_cal.src_sales" in source
    assert "FROM `main`.`mf_cal`.`src_returns` AS f" in source
    assert ") _kt_t WHERE COALESCE(LOWER(CAST(_kt_t.`date_flag` AS STRING))" in source
    sales = yaml.safe_load(answer["yaml"]["Sales"])["source"]
    assert "src_daily" in sales and "_kt_t WHERE" in sales


def test_rewrite_rules() -> None:
    from src.services.tools.metric_view_utils.disconnected_totals import _Model
    from src.services.tools.metric_view_utils.multi_fact_dimensions import (
        disconnected_tables,
    )
    from src.services.tools.metric_view_utils.multi_fact_totals import rewrite

    rels = [_rel("Sales", "Calendar"), _rel("Daily", "LocalDateTable_9")]
    assert disconnected_tables(rels, {"Sales", "Daily", "Calendar"}) == {"Daily"}
    assert disconnected_tables([], {"Sales", "Daily"}) == set()  # nothing known

    from src.services.tools.metric_view_utils.data_classes import TableInfo

    infos = {
        "Daily": TableInfo(
            table_name="Daily",
            source_table="main.s.daily",
            aggregate_columns=[],
            group_by_columns=["day", "month"],
            calculated_columns=[],
            is_fact=False,
            full_sql="SELECT day, month FROM main.s.daily",
        )
    }
    tm = _Model([], infos, rels)
    out, totals, refused = rewrite("DIVIDE([X], COUNTROWS(Daily))", {"Daily"}, tm, "v")
    assert out == "DIVIDE([X], MAX(v[_kasal_total_daily_rows_countrows]))"
    assert [t.function for t in totals] == ["COUNTROWS"] and refused == ""
    filtered = "CALCULATE(COUNTROWS(Daily), Daily[month] = 1)"
    out, totals, refused = rewrite(filtered, {"Daily"}, tm, "v")
    assert out.startswith("MAX(v[_kasal_total_daily_rows_countrows_f")
    assert totals[0].where == "COALESCE(TRY_CAST(_kt_t.`month` AS DOUBLE) = 1, FALSE)"
    other = "CALCULATE(COUNTROWS(Daily), Daily[month] = Sales[m])"
    out, totals, refused = rewrite(other, {"Daily"}, tm, "v")
    assert (out, totals) == (other, [])
    assert refused == (
        "the total over Daily is not a constant: its filter compares with the column "
        "Sales[m]"
    )


def test_without_time_intelligence_the_relationships_say_it() -> None:
    plain = [m for m in model.MEASURES if "PY" not in m[0]]
    answer = model.generate(ON, measures=plain)
    info = answer["limitations"]["multi_fact_views"]
    assert info["dimensions"] == {
        "Calendar": "the one side of the relationships from Returns, Sales, Targets"
    }
    assert "Net Sales per Month" in info["views"][VIEW]["measures"]


# ── The YAML ──────────────────────────────────────────────────────────────


def test_wrapper_shapes(view: dict[str, Any]) -> None:
    m = _measures(view)
    assert m["total_activity"]["expr"].count("MEASURE(") >= 3
    assert m["kpi_value"]["expr"] == (
        "CASE kpi_pick_kpi WHEN 'Sales' THEN MEASURE(sales_amount) WHEN 'Returns' THEN "
        "MEASURE(refunds) WHEN 'Target' THEN MEASURE(target_value) "
        "ELSE MEASURE(sales_amount) END"
    )
    assert any(p["name"] == "kpi_pick_kpi" for p in view["parameters"])
    # Prior-year branches: each fact's prior year is a window on the calendar's month.
    for name in ("sales_py", "refunds_py"):
        window = m[name]["window"][0]
        assert (window["order"], window["offset"]) == ("date_key_month", "-1 year")
    assert "MEASURE(sales_py)" in m["net_sales_py"]["expr"]
    assert "MEASURE(refunds_py)" in m["net_sales_py"]["expr"]
    assert m["kpi_py"]["expr"].startswith(
        "CASE kpi_pick_kpi WHEN 'Sales' THEN MEASURE(sales_py)"
    )


def test_an_aggregate_of_the_calendar_reads_every_fact(
    view: dict[str, Any], answer_on: dict[str, Any]
) -> None:
    m = _measures(view)
    assert m["last_month"]["expr"] == "MAX(calendar.month)"
    rows = _rows(answer_on, VIEW)
    for name in ("Last Month", "Net Sales per Month"):
        assert "aggregates calendar values of the facts' rows" in (
            rows[name]["stated_difference"]
        ), name
    assert "calendar" not in rows["Net Sales"]["stated_difference"]


# ── Executed on SQLite, compared with Power BI's values ───────────────────


def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(":memory:")
    for table, cols in model.TABLES.items():
        con.execute(f"CREATE TABLE {table} ({', '.join(cols)})")
        holes = ", ".join("?" for _ in cols)
        con.executemany(f"INSERT INTO {table} VALUES ({holes})", model.ROWS[table])
    return con


def _local(sql: str) -> str:
    """Unity Catalog names as the SQLite tables, and Spark's casts in SQLite's words."""
    sql = re.sub(rf"`main`\.`{model.SCHEMA_NAME}`\.`(\w+)`", r"\1", sql)
    sql = re.sub(rf"\bmain\.{model.SCHEMA_NAME}\.(\w+)", r"\1", sql)
    sql = re.sub(r"\bTRY_CAST\((.+?) AS DOUBLE\)", r"CAST(\1 AS REAL)", sql)
    return sql.replace(" AS STRING)", " AS TEXT)")


def _expand(name: str, measures: dict[str, dict[str, Any]]) -> str:
    return re.sub(
        r"MEASURE\((\w+)\)",
        lambda m: f"({_expand(m.group(1), measures)})",
        measures[name]["expr"],
    )


def _query(
    view: dict[str, Any], measure: str, by: list[str], kpi: str | None = None
) -> dict[tuple, Any]:
    dims = {d["name"]: d["expr"] for d in view["dimensions"]}
    expr = _expand(measure, _measures(view))
    if kpi is not None:
        expr = re.sub(r"\bkpi_pick_kpi\b", f"'{kpi}'", expr)
    joins = " ".join(
        f"LEFT JOIN {_local(j['source'])} AS {j['name']} ON {j['on']}"
        for j in view["joins"]
    )
    select = [f"{dims[d]} AS {d}" for d in by] + [f"{expr} AS value"]
    sql = (
        f"SELECT {', '.join(select)} FROM ({_local(view['source'])}) AS source {joins}"
    )
    if by:
        sql += " GROUP BY " + ", ".join(dims[d] for d in by)
    return {tuple(r[:-1]): r[-1] for r in _connect().execute(sql).fetchall()}


def _by(table: str, key: int, value: int) -> dict[Any, float]:
    out: dict[Any, float] = defaultdict(float)
    for row in model.ROWS[table]:
        out[row[key]] += row[value]
    return dict(out)


def test_sum_of_three_facts_by_company(view: dict[str, Any]) -> None:
    names = dict(model.ROWS["company"])
    expected: dict[tuple, float] = defaultdict(float)
    for table, col in (("sales", 2), ("returns", 2), ("targets", 2)):
        for code, value in _by(table, 1, col).items():
            expected[(names[code],)] += value
    assert _query(view, "total_activity", ["company_name"]) == pytest.approx(
        dict(expected)
    )


def test_net_sales_by_year(view: dict[str, Any]) -> None:
    sales = defaultdict(float)
    for d, _c, v in model.ROWS["sales"]:
        sales[int(d[:4])] += v
    refunds = defaultdict(float)
    for d, _c, v in model.ROWS["returns"]:
        refunds[int(d[:4])] += v
    got = _query(view, "net_sales", ["year"])
    assert got == pytest.approx({(y,): sales[y] - refunds[y] for y in (2023, 2024)})


def test_the_selector_picks_its_facts_branch(view: dict[str, Any]) -> None:
    by_company = {"Target": _by("targets", 1, 2), "Returns": _by("returns", 1, 2)}
    for kpi, expected in by_company.items():
        got = _query(view, "kpi_value", ["company_code"], kpi)
        assert {k[0]: v for k, v in got.items() if v is not None} == pytest.approx(
            expected
        ), kpi


def test_net_sales_per_month_by_year(view: dict[str, Any]) -> None:
    """Every month of the calendar has a fact row here, so MAX(month) is Power BI's."""
    got = _query(view, "net_sales_per_month", ["year"])
    assert got[(2024,)] == pytest.approx((220.0 - 7.0) / 2)
    assert got[(2023,)] == pytest.approx((30.0 - 1.0) / 2)


def _daily_days() -> int:
    return len(model.ROWS["daily"])


def test_a_disconnected_total_by_year_equals_dax(view: dict[str, Any]) -> None:
    """DAX: COUNTROWS(Daily) is 7 in every cell (no relationship filters it)."""
    got = _query(view, "net_sales_per_day", ["year"])
    assert got == pytest.approx(
        {(2023,): (30.0 - 1.0) / _daily_days(), (2024,): (220.0 - 7.0) / _daily_days()}
    )
    total = _query(view, "net_sales_per_day", [])[()]
    assert total == pytest.approx((250.0 - 8.0) / _daily_days())
    # Grouped by a month with only one fact's rows the total is still there.
    by_month = _query(view, "days_in_calendar", ["date_key"])
    assert set(by_month.values()) == {_daily_days()}


def test_filtered_totals_equal_dax(view: dict[str, Any]) -> None:
    """Counted by hand on the daily rows: the flag "" and NULL are BLANK in DAX."""
    january = sum(1 for _d, m, _f in model.ROWS["daily"] if m == 1)
    got = _query(view, "net_sales_per_january_day", ["year"])
    assert got[(2024,)] == pytest.approx((220.0 - 7.0) / january)
    assert _query(view, "net_sales_x_current_month", ["year"]) == pytest.approx(
        {(2023,): 29.0 * 3, (2024,): 213.0 * 3}
    )
    for name, expected in (
        (
            "late_flagged_days",
            2,
        ),  # "Current Date" and "Yesterday", case aside, month <> 1
        ("not_current_days", 6),  # the NULL flag is BLANK <> "Current Date"
        ("blank_flag_days", 5),  # four "" and one NULL
        ("days_from_february", 5),
    ):
        assert _query(view, name, [])[()] == expected, name
    total = _query(view, "net_sales_per_flagged_day", [])[()]
    assert total == pytest.approx((250.0 - 8.0) / 18)


def test_a_disconnected_max_by_company_equals_dax(view: dict[str, Any]) -> None:
    latest = max(m for _d, m, _f in model.ROWS["daily"])
    names = dict(model.ROWS["company"])
    expected: dict[tuple, float] = defaultdict(float)
    for table in ("sales", "returns"):
        for code, value in _by(table, 1, 2).items():
            expected[(names[code],)] += value
    got = _query(view, "activity_x_latest_month", ["company_name"])
    assert got == pytest.approx({k: v * latest for k, v in expected.items()})


# ── The rules, on their own ───────────────────────────────────────────────


def _rel(many: str, one: str, active: bool = True) -> dict[str, Any]:
    return {
        "from_table": many,
        "to_table": one,
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": active,
    }


def test_date_tables_from_the_config_and_the_dax() -> None:
    # The fiscal-calendar guess is not a signal: it also matches facts.
    config = {"date_tables": ["Dates"], "fiscal_calendar_tables": {"Fiscal": ["x"]}}
    mapping = [
        {"dax_expression": "TOTALYTD(SUM(Sales[amount]), 'Day Table'[Date])"},
        {"dax_expression": "[x]", MARK: {"dax": "", "calendar": "Weeks"}},
        {"dax_expression": "CALCULATE([S], DATEADD(Periods[d], -1, YEAR))"},
        {"dax_expression": "SUM(Sales[amount])"},
    ]
    found = date_tables(config, mapping)
    assert set(found) == {"Dates", "Day Table", "Weeks", "Periods"}
    assert found["Dates"] == "Power BI marks it as a date table"


def test_a_facts_own_date_column_does_not_make_it_a_date_table() -> None:
    """``SAMEPERIODLASTYEAR(Sales[order_date])`` is valid DAX on a fact's column; a table
    that is the many side of a relationship is not taken as a date table for it."""
    from types import SimpleNamespace

    from src.services.tools.metric_view_utils.multi_fact_dimensions import (
        conformed_dimensions,
    )

    pipeline = SimpleNamespace(
        config={},
        mapping=[{"dax_expression": "SAMEPERIODLASTYEAR(Sales[order_date])"}],
        _model_relationships=[_rel("Sales", "Company"), _rel("Returns", "Company")],
    )
    assert conformed_dimensions(pipeline, {"Sales", "Returns"}) == {}
    pipeline.config = {"date_tables": ["Sales"]}  # marked in Power BI: trusted
    assert conformed_dimensions(pipeline, {"Sales"}) == {
        "Sales": "a date table (Power BI marks it as a date table)"
    }


def test_marked_date_tables_from_the_tmdl() -> None:
    from src.services.tools.metric_view_utils.tmdl_enrichment import (
        extract_date_tables_from_tmdl,
    )

    def part(name: str, body: str) -> dict[str, str]:
        return {"path": f"definition/tables/{name}.tmdl", "payload": body}

    parts = [
        part("Dates", "table Dates\n\tdataCategory: Time\n\n\tcolumn Date\n"),
        # A column's data category is not the table's.
        part("Geo", "table Geo\n\tcolumn City\n\t\tdataCategory: Time\n"),
        part("Fiscal", "table 'Fiscal Weeks'\n\tlineageTag: x\n\tdataCategory: Time\n"),
        part("Auto", "table LocalDateTable_1\n\tdataCategory: Time\n"),
        {"path": "definition/model.tmdl", "payload": "dataCategory: Time"},
    ]
    assert extract_date_tables_from_tmdl(parts) == ["Dates", "Fiscal Weeks"]


def test_one_side_tables() -> None:
    views = {"Lines", "Header", "Calendar", "Product", "Budget"}
    rels = [
        _rel("Lines", "Header"),
        _rel("Header", "Customer"),  # the header is a many side: it stays a fact
        _rel("Lines", "Calendar"),
        _rel("Header", "Calendar"),
        _rel("Calendar", "LocalDateTable_1"),  # an automatic date table does not count
        _rel("Lines", "Product"),
        _rel("Product", "Category"),  # a snowflake level: Product stays a fact
        _rel("Budget", "Calendar", active=False),
    ]
    assert one_side_tables(rels, views, set()) == {"Calendar": ["Header", "Lines"]}
    # One-to-many written the other way round is the same relationship.
    flipped = [
        {
            "from_table": "Calendar",
            "to_table": "Lines",
            "from_cardinality": "One",
            "to_cardinality": "Many",
        }
    ]
    assert one_side_tables(flipped, views, set()) == {"Calendar": ["Lines"]}


def test_facts_on_one_table_by_different_columns_are_named() -> None:
    identities = {
        "A": {("main.s.cal", "source.{0} = {dim}.period", "[]")},
        "B": {("main.s.cal", "source.{0} = {dim}.date", "[]")},
    }
    assert "they all join main.s.cal, but on different columns" in (
        _same_table_other_key({"A", "B"}, identities)
    )
    assert _same_table_other_key({"A"}, {"A": set()}) == ""
