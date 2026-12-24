"""The SQL helpers of the multi-fact views: aggregate tagging, references, the union."""

from __future__ import annotations

from src.services.tools.metric_view_utils.multi_fact_sql import (
    Arm,
    aggregate_calls,
    alias_refs,
    bare_names,
    measure_refs,
    rename_alias,
    source_columns,
    tag_aggregates,
    union_sql,
)

TAG = "source.kasal_fact = 'Sales'"


def test_tags_every_aggregate() -> None:
    assert tag_aggregates("SUM(source.a) / COUNT(*)", "Sales") == (
        f"SUM(source.a) FILTER (WHERE {TAG}) / COUNT(*) FILTER (WHERE {TAG})"
    )


def test_distinct_count_and_nested_parentheses() -> None:
    sql = "COUNT(DISTINCT (source.a)) + MAX(COALESCE(source.b, 0))"
    assert tag_aggregates(sql, "Sales") == (
        f"COUNT(DISTINCT (source.a)) FILTER (WHERE {TAG}) + "
        f"MAX(COALESCE(source.b, 0)) FILTER (WHERE {TAG})"
    )


def test_an_existing_filter_gets_the_tag_added() -> None:
    sql = "SUM(source.a) FILTER (WHERE channel = 'Online' OR x = 1)"
    assert tag_aggregates(sql, "Sales") == (
        f"SUM(source.a) FILTER (WHERE (channel = 'Online' OR x = 1) AND {TAG})"
    )


def test_measure_references_strings_and_windows_are_left_alone() -> None:
    sql = "MEASURE(sum_a) + LEN('SUM(x)') + SUM(source.a) OVER (PARTITION BY b)"
    assert tag_aggregates(sql, "Sales") == sql
    assert measure_refs("MEASURE(a) / MEASURE(`b c`)") == ["a", "b c"]


def test_tagging_twice_changes_nothing() -> None:
    once = tag_aggregates("SUM(source.a)", "Sales")
    assert tag_aggregates(once, "Returns") == once


def test_a_quote_in_the_fact_name_is_escaped() -> None:
    assert "= 'O''Brien'" in tag_aggregates("SUM(source.a)", "O'Brien")


def test_aggregate_calls_skip_a_column_named_like_a_function() -> None:
    assert aggregate_calls("source.sum + 1") == []
    assert len(aggregate_calls("sum(source.sum)")) == 1


def test_references() -> None:
    text = "SUM(source.`Net Value`) FILTER (WHERE product.cat = 'a.b' AND channel = 1)"
    assert source_columns(text) == {"Net Value"}
    assert alias_refs(text) == {"product"}
    assert {"channel", "product"} <= bare_names(text.replace("source.", " "))
    assert rename_alias("product.cat = 'product.x'", "product", "p2") == (
        "p2.cat = 'product.x'"
    )


def _builder():
    from types import SimpleNamespace

    from src.services.tools.metric_view_utils.multi_fact_builder import _Builder

    b = object.__new__(_Builder)
    b.g = SimpleNamespace(facts=["Orders", "Shipments"])
    b.known = {
        "Orders": {"qty": "qty", "company_code": "company_code"},
        "Shipments": {"cost": "cost", "company_code": "company_code"},
    }
    b.joiners = {"product": {"Orders"}, "company": {"Orders", "Shipments"}}
    b.joins = []  # no join of its own: an alias a fact does not join has no twin here
    return b


def test_an_aggregate_belongs_to_the_one_fact_whose_columns_it_reads() -> None:
    b = _builder()
    assert b._owner("SUM(source.cost)") == "Shipments"
    assert b._owner(
        "COUNT(DISTINCT source.company_code) FILTER (WHERE product.x = 1)"
    ) == ("Orders")


def test_an_aggregate_of_no_fact_or_two_facts_is_refused() -> None:
    import pytest

    from src.services.tools.metric_view_utils.multi_fact_builder import _Refusal

    b = _builder()
    with pytest.raises(_Refusal, match="reads no fact column"):
        b._owner("COUNT(*)")
    with pytest.raises(_Refusal, match="one aggregate must read one fact"):
        b._owner("COUNT(DISTINCT source.company_code)")
    with pytest.raises(_Refusal, match="one aggregate must read one fact"):
        b._owner("SUM(source.qty + source.cost)")


def test_union_aligns_the_columns_and_tags_the_rows() -> None:
    arms = [
        Arm("A", "`c`.`s`.`a`", "", "f.x > 0", {"x": "x", "k": "ka"}),
        Arm("B", "", "SELECT * FROM t", "", {"y": "y", "k": "kb"}),
    ]
    sql = union_sql(arms, ["x", "y", "k"])
    first, second = sql.split("\nUNION ALL\n")
    assert first == (
        "SELECT\n  'A' AS kasal_fact,\n  f.`x` AS `x`,\n  NULL AS `y`,\n  f.`ka` AS `k`\n"
        "FROM `c`.`s`.`a` AS f\nWHERE f.x > 0"
    )
    assert second.endswith("FROM (SELECT * FROM t) AS f")
    assert "NULL AS `x`" in second and "f.`kb` AS `k`" in second


def test_a_quote_in_a_fact_name_stays_in_its_tag():
    # Databricks reads 'O''Neil' as "ONeil": the tag is written with a backslash.
    sql = union_sql([Arm("O'Neil", "`c`.`s`.`a`", "", "", {"x": "x"})], ["x"])
    assert sql.startswith("SELECT\n  'O\\'Neil' AS kasal_fact,")
