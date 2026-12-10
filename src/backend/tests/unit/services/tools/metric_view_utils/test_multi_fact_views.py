"""Option ``multi_fact_views``: measures over several facts on one combined view.

A made-up model (``multi_fact_model``): Orders and Shipments share Calendar and Company, only
Orders relates to Product, Visits relates only to Channel. The YAML is checked, then the
combined view is executed on SQLite (its UNION ALL source, its joins, its measures with
``MEASURE()`` expanded) and compared with values computed by hand the way Power BI computes
them (a relationship filters the facts it reaches; a fact it does not reach is unfiltered).
"""

from __future__ import annotations

import re
import sqlite3
from collections import defaultdict
from typing import Any

import pytest
import yaml

from tests.unit.services.tools.metric_view_utils import multi_fact_model as model

VIEW = "multi_fact_orders_shipments"
ON = {"multi_fact_views": "conformed"}


@pytest.fixture(scope="module")
def answer_off() -> dict[str, Any]:
    return model.generate({})


@pytest.fixture(scope="module")
def answer_on() -> dict[str, Any]:
    return model.generate(ON)


@pytest.fixture(scope="module")
def view(answer_on: dict[str, Any]) -> dict[str, Any]:
    return yaml.safe_load(answer_on["yaml"][VIEW])


def _measures(view: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m["name"]: m for m in view["measures"]}


# ── The option ────────────────────────────────────────────────────────────


def test_off_by_default_adds_no_view(answer_off: dict[str, Any]) -> None:
    assert not any(k.startswith("multi_fact") for k in answer_off["yaml"])
    assert "multi_fact_views" not in (answer_off.get("limitations") or {})


def test_the_facts_views_are_the_same_with_the_option_on(
    answer_off: dict[str, Any], answer_on: dict[str, Any]
) -> None:
    for fact in ("Orders", "Shipments", "Budget"):
        assert answer_on["yaml"][fact] == answer_off["yaml"][fact], fact


def test_read_mode_unions_the_facts_source_views() -> None:
    answer = model.generate({**ON, "read_from_source_layer": True})
    view = yaml.safe_load(answer["yaml"][VIEW])
    # Orders' own view reads a query over its source view (it carries the disconnected
    # total over Budget since that works in read mode too); its arm reads the same query.
    assert "FROM main.mf_test.src_orders" in view["source"]
    assert "main.mf_test.src_budget" in view["source"]
    assert "FROM `main`.`mf_test`.`src_shipments` AS f" in view["source"]
    assert {j["source"] for j in view["joins"]} == {
        "main.mf_test.src_calendar",
        "main.mf_test.src_company",
        "main.mf_test.src_product",
    }
    # The combined view reads no source view of its own.
    assert VIEW not in str(answer.get("source_layer_ddl") or "")


def test_unknown_value_is_off() -> None:
    from src.services.tools.metric_view_utils import multi_fact_views

    assert multi_fact_views.mode({"multi_fact_views": "yes please"}) == "off"
    assert multi_fact_views.mode({}) == "off"
    assert multi_fact_views.enabled({"multi_fact_views": " Conformed "})


# ── The YAML ──────────────────────────────────────────────────────────────


def test_source_is_a_tagged_union_of_the_facts(view: dict[str, Any]) -> None:
    source = view["source"]
    assert "UNION ALL" in source
    assert "'Orders' AS kasal_fact" in source
    assert "'Shipments' AS kasal_fact" in source
    # Each arm reads what the fact's view reads.
    assert "`main`.`mf_test`.`shipments` AS f" in source


def test_joins_are_declared_once_on_their_own_key(view: dict[str, Any]) -> None:
    joins = {j["name"]: j["on"] for j in view["joins"]}
    assert joins == {
        "calendar": "source.kasal_calendar_key = calendar.date",
        "company": "source.kasal_company_key = company.company_code",
        "product": "source.kasal_product_key = product.product_id",
    }
    # Shipments has no Product relationship: its arm leaves the key NULL.
    shipments_arm = view["source"].split("UNION ALL")[1]
    assert "NULL AS `kasal_product_key`" in shipments_arm


def test_base_measures_are_the_facts_with_the_tag(
    view: dict[str, Any], answer_on: dict[str, Any]
) -> None:
    measures = _measures(view)
    orders = _measures(yaml.safe_load(answer_on["yaml"]["Orders"]))
    assert orders["order_amount"]["expr"] == "SUM(source.amount)"
    assert measures["order_amount"]["expr"] == (
        "SUM(source.amount) FILTER (WHERE kasal_fact = 'Orders')"
    )
    assert measures["customers"]["expr"] == (
        "COUNT(DISTINCT source.customer_id) FILTER (WHERE kasal_fact = 'Orders')"
    )


def test_combining_measures_compose_the_copies(view: dict[str, Any]) -> None:
    measures = _measures(view)
    assert measures["fill_rate"]["expr"] == (
        "MEASURE(shipped_qty) / NULLIF(MEASURE(order_qty), 0)"
    )
    # An aggregate the measure writes itself is tagged with the fact of its column.
    assert "SUM(source.cost) FILTER (WHERE kasal_fact = 'Shipments')" in (
        measures["net_amount"]["expr"]
    )
    # A measure is defined after every measure it reads.
    order = [m["name"] for m in view["measures"]]
    for name, m in measures.items():
        for ref in re.findall(r"MEASURE\((\w+)\)", m["expr"]):
            assert order.index(ref) < order.index(name), (ref, name)


def test_selection_measure_over_two_facts(view: dict[str, Any]) -> None:
    expr = _measures(view)["selected_kpi"]["expr"]
    assert expr.startswith(
        "CASE kpi_selector_kpi WHEN 'Orders' THEN MEASURE(order_amount)"
    )
    assert "SUM(source.shipped_qty) FILTER (WHERE kasal_fact = 'Shipments')" in expr
    assert any(p["name"] == "kpi_selector_kpi" for p in view.get("parameters") or [])


def test_stated_differences_name_the_dimensions_that_do_not_reach(
    answer_on: dict[str, Any],
) -> None:
    rows = {
        r["original_name"]: r for r in answer_on["resolved_measures_by_table"][VIEW]
    }
    for name in ("Fill Rate", "Amount Plus Cost", "Cost per Customer", "Net Amount"):
        diff = rows[name]["stated_difference"]
        assert "product_id, product_name the part of Shipments is blank" in diff, name
    # Every dimension of the view reaches Orders: its own measures are exact.
    assert rows["Order Amount"]["stated_difference"] == ""
    assert rows["Customers"]["stated_difference"] == ""
    assert "Shipments is blank" in rows["Shipping Cost"]["stated_difference"]


def test_facts_with_no_conformed_dimension_stay_a_gap(
    answer_on: dict[str, Any],
) -> None:
    refused = answer_on["limitations"]["multi_fact_views"]["refused"]
    assert set(refused) == {"Orders per Visit"}
    assert "share no conformed dimension" in refused["Orders per Visit"]
    # Its home view (Orders) keeps it as untranslated, with that view's reason.
    items = {i["original_name"]: i for i in answer_on["untranslatable_items"]}
    assert "Orders per Visit" in items
    assert not any(
        r["original_name"] == "Orders per Visit"
        for r in answer_on["resolved_measures_by_table"].get(VIEW, [])
    )


def test_an_unplaced_measure_carries_the_refusal() -> None:
    from src.services.tools.metric_view_utils.multi_fact_builder import REASON_KEY
    from src.services.tools.metric_view_utils.unplaced_measures import unplaced_reason

    row = {"original_name": "X", REASON_KEY: "multi-fact view: no shared dimension"}
    assert unplaced_reason(row, "__unassigned__", {}, {}).endswith(
        "; multi-fact view: no shared dimension"
    )


def test_every_measure_is_in_a_view_or_has_a_reason(answer_on: dict[str, Any]) -> None:
    placed = {
        r[key]
        for rows in answer_on["resolved_measures_by_table"].values()
        for r in rows
        for key in ("original_name", "measure_name")
    }
    reasons = {i["original_name"] for i in answer_on["untranslatable_items"]}
    for name, _dax, _home in model.MEASURES:
        # A column sum a view carries as its base measure has the column's name.
        snake = name.lower().replace(" ", "_")
        assert name in placed or snake in placed or name in reasons, name


# ── Executed on SQLite, compared with Power BI's values ───────────────────


def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(":memory:")
    for table, cols in model.TABLES.items():
        con.execute(f"CREATE TABLE {table} ({', '.join(cols)})")
        holes = ", ".join("?" for _ in cols)
        con.executemany(f"INSERT INTO {table} VALUES ({holes})", model.ROWS[table])
    return con


def _local(sql: str) -> str:
    """Unity Catalog names as the SQLite tables."""
    sql = re.sub(r"`main`\.`mf_test`\.`(\w+)`", r"\1", sql)
    return re.sub(r"\bmain\.mf_test\.(\w+)", r"\1", sql)


def _expand(name: str, measures: dict[str, dict[str, Any]]) -> str:
    expr = measures[name]["expr"]
    return re.sub(
        r"MEASURE\((\w+)\)", lambda m: f"({_expand(m.group(1), measures)})", expr
    )


def _query(
    view: dict[str, Any],
    measure: str,
    by: list[str],
    params: dict[str, str] | None = None,
) -> dict[tuple, Any]:
    """The view's value of ``measure`` grouped by the dimensions ``by``, as a metric view
    query computes it: the source, its LEFT OUTER dimension joins, one group per value.
    """
    dims = {d["name"]: d["expr"] for d in view["dimensions"]}
    expr = _expand(measure, _measures(view))
    for name, value in (params or {}).items():
        expr = re.sub(rf"\b{name}\b", f"'{value}'", expr)
    joins = " ".join(
        f"LEFT JOIN {_local(j['source'])} AS {j['name']} ON {j['on']}"
        for j in view["joins"]
    )
    select = [f"{dims[d]} AS {d}" for d in by]
    sql = (
        f"SELECT {', '.join(select + [f'{expr} AS value'])} "
        f"FROM ({_local(view['source'])}) AS source {joins}"
    )
    if by:
        sql += " GROUP BY " + ", ".join(dims[d] for d in by)
    rows = _connect().execute(sql).fetchall()
    return {tuple(r[:-1]): r[-1] for r in rows}


def _month(date: str) -> int:
    return int(date[5:7])


def _sum(rows: list[tuple], col: int, keep=lambda r: True) -> float | None:
    values = [r[col] for r in rows if keep(r)]
    return sum(values) if values else None


def _divide(a: float | None, b: float | None) -> float | None:
    """DAX DIVIDE: blank when the divisor is blank or 0."""
    if a is None or not b:
        return None
    return a / b


ORDERS, SHIPMENTS = model.ROWS["orders"], model.ROWS["shipments"]


def test_fill_rate_grand_total(view: dict[str, Any]) -> None:
    expected = _divide(_sum(SHIPMENTS, 2), _sum(ORDERS, 5))
    assert _query(view, "fill_rate", [])[()] == pytest.approx(expected)


def test_fill_rate_by_month_and_company_equals_power_bi(view: dict[str, Any]) -> None:
    got = _query(view, "fill_rate", ["month", "company_code"])
    expected = {}
    for month in (1, 2, 3):
        for company in ("C1", "C2"):
            shipped = _sum(
                SHIPMENTS, 2, lambda r: _month(r[0]) == month and r[1] == company
            )
            ordered = _sum(
                ORDERS, 5, lambda r: _month(r[0]) == month and r[1] == company
            )
            if shipped is not None or ordered is not None:
                expected[(month, company)] = _divide(shipped, ordered)
    assert got.keys() == expected.keys()
    for key, value in expected.items():
        assert (
            got[key] == pytest.approx(value) if value is not None else got[key] is None
        )


def test_sum_of_two_facts_by_company(view: dict[str, Any]) -> None:
    got = _query(view, "amount_plus_cost", ["company_name"])
    names = dict(model.ROWS["company"])
    expected: dict[tuple, float] = defaultdict(float)
    for r in ORDERS:
        expected[(names[r[1]],)] += r[4]
    for r in SHIPMENTS:
        expected[(names[r[1]],)] += r[3]
    assert got == pytest.approx(dict(expected))


def test_distinct_count_is_exact_at_every_grain(view: dict[str, Any]) -> None:
    by_year = _query(view, "cost_per_customer", ["year"])
    customers = len({r[3] for r in ORDERS})
    assert by_year[(2024,)] == pytest.approx(_sum(SHIPMENTS, 3) / customers)
    by_month = _query(view, "customers", ["month"])
    for month in (1, 2):
        assert by_month[(month,)] == len(
            {r[3] for r in ORDERS if _month(r[0]) == month}
        )
    # The months add up to more than the year: no pre-aggregate could give both.
    assert sum(v for v in by_month.values() if v) > customers


def test_a_dimension_one_fact_has_blanks_the_other_part(view: dict[str, Any]) -> None:
    """Grouped by product (Orders only): Power BI divides the unfiltered shipped total by
    each product's ordered quantity; the view leaves the Shipments part blank there and
    puts it on the row of no product. This is the measure's stated difference."""
    got = _query(view, "fill_rate", ["product_name"])
    assert got[("Bike",)] is None and got[("Helmet",)] is None
    shipped = _query(view, "shipped_qty", ["product_name"])
    assert shipped[(None,)] == pytest.approx(_sum(SHIPMENTS, 2))
    ordered = _query(view, "order_qty", ["product_name"])
    assert ordered[("Bike",)] == pytest.approx(_sum(ORDERS, 5, lambda r: r[2] == "P1"))


def test_selection_picks_the_branch_of_its_fact(view: dict[str, Any]) -> None:
    shipped = _query(view, "selected_kpi", ["month"], {"kpi_selector_kpi": "Shipped"})
    ordered = _query(view, "selected_kpi", ["month"], {"kpi_selector_kpi": "Orders"})
    for month in (1, 2):
        assert shipped[(month,)] == pytest.approx(
            _sum(SHIPMENTS, 2, lambda r: _month(r[0]) == month)
        )
        assert ordered[(month,)] == pytest.approx(
            _sum(ORDERS, 4, lambda r: _month(r[0]) == month)
        )
    assert ordered[(3,)] is None  # no order in March: blank, as in Power BI


def test_net_amount_with_a_blank_part(view: dict[str, Any]) -> None:
    """[Order Amount] - SUM(Shipments[cost]): in March there are shipments and no orders;
    DAX treats the blank amount as 0 in the subtraction."""
    got = _query(view, "net_amount", ["month"])
    march_cost = _sum(SHIPMENTS, 3, lambda r: _month(r[0]) == 3)
    assert got[(3,)] == pytest.approx(-march_cost)
    jan = _sum(ORDERS, 4, lambda r: _month(r[0]) == 1) - _sum(
        SHIPMENTS, 3, lambda r: _month(r[0]) == 1
    )
    assert got[(1,)] == pytest.approx(jan)
