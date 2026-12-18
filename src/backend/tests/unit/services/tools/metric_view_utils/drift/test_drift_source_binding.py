"""A re-translation reads what the deployed view reads (source layer, its columns)."""

import json

from src.services.tools.metric_view_utils.drift import run_drift_check
from src.services.tools.metric_view_utils.drift.baseline import fetch_baseline
from src.services.tools.metric_view_utils.drift.source_binding import (
    baseline_binding,
    generator_overrides,
)

from .test_drift_core import BASELINE_YAML, _pbi, _sql_fn_for

READ_MODE_YAML = BASELINE_YAML.replace(
    "source: prod.sales.fact_sales", "source: prod.sales.src_fact_sales"
).replace("source: prod.sales.dim_customer", "source: prod.sales.src_dim_customer")


def _with_columns(views, columns, statements):
    describe = _sql_fn_for(views)

    def _sql(statement):
        if "information_schema.columns" in statement:
            statements.append(statement)
            rows = [
                [leaf, name, "STRING"]
                for leaf, names in columns.items()
                for name in names
            ]
            return {"success": True, "data": {"result": {"data_array": rows}}}
        return describe(statement)

    return _sql


def test_a_view_over_the_source_layer_is_read_mode_with_its_naming_and_namespace():
    views = {"prod.sales.mv_sales": READ_MODE_YAML}
    baselines = [fetch_baseline(n, _sql_fn_for(views)) for n in views]

    binding = baseline_binding(baselines, ["Fact_Sales", "Dim Customer", "Other"])

    assert (binding.naming, binding.catalog, binding.schema) == (
        "src_prefix",
        "prod",
        "sales",
    )
    assert binding.leaves == {
        "Fact_Sales": "src_fact_sales",
        "Dim Customer": "src_dim_customer",
    }


def test_a_view_over_raw_tables_needs_no_override():
    views = {"prod.sales.mv_sales": BASELINE_YAML.replace("fact_sales", "dc_raw_sales")}
    baselines = [fetch_baseline(n, _sql_fn_for(views)) for n in views]
    assert generator_overrides(baselines, {}, ["FactSales"], _sql_fn_for(views)) == {}


def test_the_generator_gets_read_mode_and_the_views_real_columns():
    """Live: a re-translation wrote ``fltp`` (the raw M column) where the deployed
    view reads ``kbi_value`` from its source-layer view."""
    views = {"prod.sales.mv_sales": READ_MODE_YAML}
    statements: list = []
    sql = _with_columns(views, {"src_fact_sales": ["kbi_value"]}, statements)
    seen: list = []

    def generate(measures, overrides):
        seen.append(overrides)
        return {}

    run_drift_check(
        ["prod.sales.mv_sales"],
        {
            "measures_json": [
                _pbi("Revenue", "SUM(Sales[Amount]) * 2", alloc="Fact_Sales")
            ]
        },
        sql_fn=sql,
        generate_fn=generate,
    )

    (overrides,) = seen
    assert overrides["config"] == {
        "read_from_source_layer": True,
        "source_layer_naming": "src_prefix",
    }
    assert (overrides["catalog"], overrides["schema_name"]) == ("prod", "sales")
    assert json.loads(overrides["source_columns_json"]) == {
        "Fact_Sales": [{"name": "kbi_value", "type": "STRING"}]
    }
    assert len(statements) == 1


def test_no_target_means_no_column_read():
    views = {"prod.sales.mv_sales": READ_MODE_YAML}
    statements: list = []
    run_drift_check(
        ["prod.sales.mv_sales"],
        {"measures_json": []},
        sql_fn=_with_columns(views, {}, statements),
        generate_fn=lambda measures, overrides: {},
    )
    assert statements == []
