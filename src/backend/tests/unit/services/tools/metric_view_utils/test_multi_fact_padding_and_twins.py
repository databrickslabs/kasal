"""Combined views: a column a fact's emitted source lacks is NULL in its arm, and a dimension
the fact reaches through its own join of the same table owns the aggregates that read it.

Made-up names throughout. The union is run on SQLite, so the padded SQL is checked as SQL.
"""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace

import pytest

from src.services.tools.metric_view_utils.multi_fact_builder import _Builder, _Join
from src.services.tools.metric_view_utils.multi_fact_projection import (
    arm_columns,
    unreadable_reason,
)
from src.services.tools.metric_view_utils.multi_fact_sql import (
    Arm,
    aggregate_calls,
    aggregate_fact,
    bare_names,
    source_reads,
    union_sql,
)


def _arm(fact: str, table: str, columns: dict[str, str], have) -> Arm:
    return Arm(
        fact=fact,
        table=table,
        query="",
        where="",
        columns=arm_columns(columns, {}, have),
    )


# ── Padding: a column the fact's emitted source lacks is NULL, not f.<col> ───────────────


def test_a_column_the_fact_lacks_is_projected_as_null_and_runs_on_sqlite() -> None:
    order = ["qty", "note"]
    arms = [
        _arm(
            "Orders",
            "orders_src",
            {"qty": "qty", "note": "note"},
            frozenset({"qty", "note"}),
        ),
        _arm("Shipments", "shipments_src", {"qty": "shipped"}, frozenset({"shipped"})),
    ]
    sql = union_sql(arms, order)
    assert "f.`note`" in sql  # Orders has it
    shipments_arm = sql.split("UNION ALL")[1]
    assert "f.`note`" not in shipments_arm
    assert "NULL AS `note`" in shipments_arm

    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE orders_src (qty INTEGER, note TEXT)")
    con.execute("CREATE TABLE shipments_src (shipped INTEGER)")
    con.execute("INSERT INTO orders_src VALUES (3, 'a')")
    con.execute("INSERT INTO shipments_src VALUES (5)")
    rows = con.execute(
        f"SELECT kasal_fact, qty, note FROM ({sql}) ORDER BY kasal_fact"
    ).fetchall()
    assert rows == [("Orders", 3, "a"), ("Shipments", 5, None)]


def test_an_arm_keeps_every_column_when_the_fact_columns_are_unknown() -> None:
    columns = {"qty": "qty", "note": "note"}
    assert arm_columns(columns, {}, None) == columns


def test_a_column_read_through_a_join_is_kept_even_if_the_fact_lacks_it() -> None:
    # A snowflake parent's key: the arm reads it through the parent join, not from its own view.
    kept = arm_columns(
        {"parent_key": "parent_key"}, {"parent_key": "dim_a"}, frozenset()
    )
    assert kept == {"parent_key": "parent_key"}


# ── The measure check: an aggregate that reads a column its fact lacks is a gap ─────────


def test_a_tagged_aggregate_reading_a_column_its_fact_lacks_is_refused() -> None:
    sql = "SUM(source.cost) FILTER (WHERE source.kasal_fact = 'Shipments')"
    reason = unreadable_reason(sql, {"Shipments": frozenset({"shipped"})})
    assert "cost" in reason and "Shipments" in reason


def test_a_tagged_aggregate_reading_its_own_columns_is_kept() -> None:
    sql = "SUM(source.shipped) FILTER (WHERE source.kasal_fact = 'Shipments')"
    assert unreadable_reason(sql, {"Shipments": frozenset({"shipped"})}) == ""


def test_unknown_fact_columns_are_not_checked() -> None:
    sql = "SUM(source.cost) FILTER (WHERE source.kasal_fact = 'Shipments')"
    assert unreadable_reason(sql, {"Shipments": None}) == ""


def test_generator_helper_columns_are_not_fact_columns() -> None:
    sql = "COUNT(source._kasal_fact_row) FILTER (WHERE source.kasal_fact = 'Shipments')"
    assert source_reads(sql) == set()
    assert unreadable_reason(sql, {"Shipments": frozenset({"shipped"})}) == ""


def test_a_bare_sql_keyword_is_not_a_column() -> None:
    names = bare_names("CASE WHEN qty IS NULL THEN 0 ELSE qty END")
    assert "null" not in names and "qty" in names
    assert bare_names("`null` + 1") == {"null"}  # backticked: a quoted name, kept


def test_aggregate_fact_reads_the_tag() -> None:
    sql = "SUM(source.x) FILTER (WHERE source.kasal_fact = 'It''s')"
    (call,) = aggregate_calls(sql)
    assert aggregate_fact(call.text(sql)) == "It's"
    assert aggregate_fact("SUM(source.x)") is None


# ── Twins: a fact that reaches a dimension through its own join of the same table ───────


def _twin_builder() -> _Builder:
    """Two facts, A and B. A joins the dimension table under alias ``dim_geo`` on a plain key;
    B joins the same table under ``dim_geo_b`` on a cast key, so the two are separate union
    joins with the same source. Only B has ``shipped``."""
    table = "cat.sch.dim_geo"
    joins = [
        _Join("dim_geo", {"name": "dim_geo", "source": table}, ["kasal_dim_geo_key"]),
        _Join(
            "dim_geo_b", {"name": "dim_geo_b", "source": table}, ["kasal_dim_geo_b_key"]
        ),
    ]
    b = object.__new__(_Builder)
    b.g = SimpleNamespace(facts=["A", "B"])
    b.known = {"A": {"qty": "qty"}, "B": {"qty": "qty", "shipped": "shipped"}}
    b.joins = joins
    b.joiners = {"dim_geo": {"A"}, "dim_geo_b": {"B"}}
    return b


def test_a_fact_joining_the_same_table_under_another_alias_owns_the_aggregate() -> None:
    b = _twin_builder()
    text = "SUM(source.shipped) FILTER (WHERE dim_geo.code = 'X')"
    assert b._owner(text) == "B"


def test_the_alias_a_fact_reads_is_its_own_join_of_the_table() -> None:
    b = _twin_builder()
    assert b._alias_for("dim_geo", "A") == "dim_geo"
    assert b._alias_for("dim_geo", "B") == "dim_geo_b"
    assert b._alias_for("dim_geo", "Nobody") is None


def test_a_different_table_is_not_a_twin() -> None:
    b = _twin_builder()
    b.joins[1].join["source"] = "cat.sch.other_dim"
    assert b._alias_for("dim_geo", "B") is None


def test_the_aggregate_is_rebound_to_the_owner_alias() -> None:
    b = _twin_builder()
    sql = "SELECT SUM(source.shipped) FILTER (WHERE dim_geo.code = 'X') AS m"
    (call,) = aggregate_calls(sql)
    new_sql, new_call = b._rebind(sql, call, "B")
    assert "dim_geo_b.code" in new_sql and "dim_geo.code" not in new_sql
    assert new_call.text(new_sql).startswith("SUM(source.shipped)")


def test_the_owner_fact_keeps_its_own_alias_unchanged() -> None:
    b = _twin_builder()
    sql = "SUM(source.qty) FILTER (WHERE dim_geo.code = 'X')"
    (call,) = aggregate_calls(sql)
    assert b._rebind(sql, call, "A") == (sql, call)


@pytest.mark.parametrize("alias", ["dim_geo", "dim_geo_b"])
def test_an_alias_the_fact_joins_itself_is_its_own(alias: str) -> None:
    b = _twin_builder()
    fact = "A" if alias == "dim_geo" else "B"
    assert b._alias_for(alias, fact) == alias


def test_every_column_a_combined_measure_reads_is_projected_by_the_union() -> None:
    import re

    import yaml

    from tests.unit.services.tools.metric_view_utils import multi_fact_model as model

    answer = model.generate({"multi_fact_views": "conformed"})
    view = yaml.safe_load(answer["yaml"]["multi_fact_orders_shipments"])
    projected = {
        name.lower()
        for name in re.findall(r"AS `([^`]+)`", view["source"])
        + re.findall(r"AS (\w+)\b", view["source"])
    }
    reads: set[str] = set()
    for item in [*view["measures"], *view["dimensions"]]:
        reads |= source_reads(str(item.get("expr") or ""))
    assert reads, "the made-up combined view reads no fact column"
    assert reads <= projected, sorted(reads - projected)


def test_comp_code_is_read_through_each_facts_own_join_on_sqlite() -> None:
    """Fact A joins the dimension table plainly, fact B through a cast join of the same
    column (a separate union join). The conformed key dimension must be filled for the rows
    of both facts, so it is run on SQLite with both joins."""
    from src.services.tools.metric_view_utils.multi_fact_projection import (
        join_key_dimensions,
    )

    table = "cat.sch.dim_geo"
    plain = _Join(
        "dim_geo",
        {
            "name": "dim_geo",
            "source": table,
            "join_on": "source.kasal_k_a = dim_geo.comp_code",
        },
        ["kasal_k_a"],
        own_keys={"A": ["comp_code"]},
    )
    twin = _Join(
        "dim_geo_b",
        {
            "name": "dim_geo_b",
            "source": table,
            "join_on": "source.kasal_k_b = TRY_CAST(dim_geo_b.comp_code AS INT)",
        },
        ["kasal_k_b"],
        own_keys={"B": ["k_b"]},
    )
    joiners = {"dim_geo": {"A"}, "dim_geo_b": {"B"}}
    extra, reach = join_key_dimensions([plain, twin], joiners, [])
    (dim,) = extra
    assert dim["name"] == "comp_code"
    assert dim["expr"] == "COALESCE(dim_geo.comp_code, dim_geo_b.comp_code)"
    assert reach["comp_code"] == {"A", "B"}

    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE geo (comp_code TEXT)")
    con.executemany("INSERT INTO geo VALUES (?)", [("1001",), ("1002",)])
    con.execute(
        "CREATE TABLE union_src (kasal_fact TEXT, kasal_k_a TEXT, kasal_k_b INTEGER)"
    )
    con.executemany(
        "INSERT INTO union_src VALUES (?, ?, ?)",
        [("A", "1001", None), ("B", None, 1002)],
    )
    sql = (
        f"SELECT source.kasal_fact, {dim['expr']} AS comp_code "
        "FROM union_src AS source "
        "LEFT JOIN geo AS dim_geo ON source.kasal_k_a = dim_geo.comp_code "
        "LEFT JOIN geo AS dim_geo_b ON source.kasal_k_b = CAST(dim_geo_b.comp_code AS INT) "
        "ORDER BY source.kasal_fact"
    )
    rows = con.execute(sql).fetchall()
    assert rows == [("A", "1001"), ("B", "1002")]
    assert all(value is not None for _, value in rows)
