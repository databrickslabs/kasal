"""Regression: Step 6c returns the fact's own source table.

The auto-join loop used to reassign the variable it returned. The view was then
named after a dimension's source table, or after "" when the last join had no
resolvable source. The fact's source must come back unchanged, and each join
must still use its own dimension source.
"""

from types import SimpleNamespace

from src.services.tools.metric_view_utils.table_steps.join_autoadd import (
    auto_add_referenced_joins,
)

FACT_SOURCE = "cat.sch.fact_sales"


def _state(sql_exprs):
    translated = [SimpleNamespace(sql_expr=expr) for expr in sql_exprs]
    return SimpleNamespace(
        table_key="Sales",
        table_info=SimpleNamespace(source_table=FACT_SOURCE, dim_source_tables={}),
        translated=translated,
        switch_measures=[],
        joins=[],
        dimensions=[],
    )


def _ctx(join_key_map):
    return SimpleNamespace(
        config={"join_key_map": join_key_map},
        mquery_tables={},
        scan_data={},
    )


def test_join_from_another_source_does_not_replace_fact_source():
    join_key_map = {
        "Customer": {
            "alias": "c",
            "join_key": "cust_id",
            "source_table": "cat.sch.dim_customer",
        }
    }
    state = _state(["c.name"])

    source = auto_add_referenced_joins(state, _ctx(join_key_map))

    assert source == FACT_SOURCE
    assert state.joins == [
        {
            "name": "c",
            "source": "cat.sch.dim_customer",
            "join_on": "source.cust_id = c.cust_id",
        }
    ]


def test_unresolved_last_join_does_not_blank_the_fact_source():
    join_key_map = {
        "Customer": {
            "alias": "c",
            "join_key": "cust_id",
            "source_table": "cat.sch.dim_customer",
        },
        "Product": {"alias": "p", "join_key": "prod_id"},
    }
    state = _state(["c.name", "p.label"])

    source = auto_add_referenced_joins(state, _ctx(join_key_map))

    assert source == FACT_SOURCE
    assert [j["name"] for j in state.joins] == ["c"]
