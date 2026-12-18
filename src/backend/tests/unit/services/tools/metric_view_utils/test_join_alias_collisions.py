"""A join renamed when a dimension of the view has its name (join_alias_collisions.py).

The regression: the Power BI table ``Product`` has a column ``Product``. The view joins the
table as ``product`` and exposes its columns, so it had the dimension ``product`` and the
dimensions ``category: product.category``; Databricks read ``product`` in the second as the
STRING dimension and refused the view (INVALID_EXTRACT_BASE_FIELD_TYPE, Can't extract a value
from "product.product")."""

import json
from unittest.mock import AsyncMock, patch

import yaml

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.join_alias_collisions import (
    rename_alias,
    unshadow_join_aliases,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool


def _measure(name, sql):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category="single_table",
    )


def _spec(dimensions, measures=None):
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="main.shop.src_sales",
        view_name="sales",
        comment="",
        joins=[
            {
                "name": "product",
                "source": "main.shop.src_product",
                "join_on": "source.ProductID = product.ProductID",
                "_pbi_table": "Product",
            },
            {
                "name": "calendar",
                "source": "main.shop.src_calendar",
                "join_on": "source.Date = calendar.Date",
                "_pbi_table": "Calendar",
            },
        ],
        dimensions=dimensions,
        measures=measures or [],
        untranslatable=[],
    )


def _shadowing_spec():
    return _spec(
        [
            {"name": "product", "expr": "product.Product"},
            {"name": "category", "expr": "product.Category"},
            {"name": "month", "expr": "calendar.Month"},
        ],
        [
            _measure(
                "price_sum", "SUM(product.Price) FILTER (WHERE product.Category = 'A')"
            )
        ],
    )


class TestRenameAlias:
    def test_a_reference_to_the_alias_is_rewritten(self):
        assert rename_alias("product.Category", "product", "product_table") == (
            "product_table.Category"
        )

    def test_a_back_quoted_alias_and_another_case_are_the_same_alias(self):
        text = "`product`.`Category` || Product.Price"
        assert rename_alias(text, "product", "product_table") == (
            "product_table.`Category` || product_table.Price"
        )

    def test_another_name_is_not_rewritten(self):
        text = "product_line.x + main.product.y + source.product"
        assert rename_alias(text, "product", "product_table") == text

    def test_a_string_literal_is_not_rewritten(self):
        text = "CASE WHEN product.Category = 'product.x' THEN 1 END"
        assert rename_alias(text, "product", "product_table") == (
            "CASE WHEN product_table.Category = 'product.x' THEN 1 END"
        )


class TestUnshadowJoinAliases:
    def test_the_join_a_dimension_names_is_renamed_with_every_reference(self):
        spec = _shadowing_spec()
        unshadow_join_aliases(spec)
        assert [j["name"] for j in spec.joins] == ["product_table", "calendar"]
        assert spec.joins[0]["join_on"] == "source.ProductID = product_table.ProductID"
        assert {d["name"]: d["expr"] for d in spec.dimensions} == {
            "product": "product_table.Product",
            "category": "product_table.Category",
            "month": "calendar.Month",
        }
        assert spec.measures[0].sql_expr == (
            "SUM(product_table.Price) FILTER (WHERE product_table.Category = 'A')"
        )

    def test_a_view_without_a_collision_is_unchanged(self):
        spec = _spec([{"name": "category", "expr": "product.Category"}])
        unshadow_join_aliases(spec)
        assert [j["name"] for j in spec.joins] == ["product", "calendar"]
        assert spec.dimensions[0]["expr"] == "product.Category"

    def test_a_taken_name_gets_a_number(self):
        spec = _spec(
            [
                {"name": "product", "expr": "product.Product"},
                {"name": "product_table", "expr": "product.Code"},
            ]
        )
        unshadow_join_aliases(spec)
        assert spec.joins[0]["name"] == "product_table2"
        assert spec.dimensions[1]["expr"] == "product_table2.Code"

    def test_the_fact_join_map_follows_the_rename(self):
        fact_join_map = {"Product": {"alias": "product", "column_map": {}}}
        renamed = unshadow_join_aliases(_shadowing_spec(), fact_join_map)
        assert renamed["Product"]["alias"] == "product_table"
        assert fact_join_map["Product"]["alias"] == "product"


class TestEmittedView:
    def test_no_dimension_of_the_emitted_view_has_a_joins_name(self):
        view = yaml.safe_load(emit_yaml(_shadowing_spec()))
        joins = {j["name"].lower() for j in view["joins"]}
        dims = {d["name"]: d["expr"] for d in view["dimensions"]}
        assert not joins & {name.lower() for name in dims}
        assert dims["category"] == "product_table.Category"

    def test_a_table_with_a_column_of_its_own_name_through_the_generator(self):
        mquery = [
            {
                "table_name": "Sales",
                "transpiled_sql": "SELECT ProductID, Amount FROM main.shop.src_sales",
                "validation_passed": "Yes",
            },
            {
                "table_name": "Product",
                "transpiled_sql": (
                    "SELECT ProductID, Product, Category FROM main.shop.src_product"
                ),
                "validation_passed": "Yes",
            },
        ]
        relationships = [
            {
                "from_table": "Sales",
                "from_column": "ProductID",
                "to_table": "Product",
                "to_column": "ProductID",
                "from_cardinality": "Many",
                "to_cardinality": "One",
                "is_active": True,
            }
        ]
        measures = [
            {
                "measure_name": "net_sales",
                "original_name": "Net Sales",
                "dax_expression": "SUM(Sales[Amount])",
                "proposed_allocation": "Sales",
            }
        ]
        with patch.object(
            UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
        ):
            raw = UCMetricViewGeneratorTool()._run(
                measures_json=json.dumps(measures),
                mquery_json=json.dumps(mquery),
                relationships_json=json.dumps(relationships),
                config_json="{}",
                catalog="main",
                schema_name="shop",
                use_llm_fallback=False,
            )
        view = yaml.safe_load(json.loads(raw)["yaml"]["Sales"])
        joins = {j["name"].lower() for j in view["joins"]}
        dims = {d["name"]: d["expr"] for d in view["dimensions"]}
        assert "product" in dims and "category" in dims
        assert not joins & {name.lower() for name in dims}
        alias = dims["category"].split(".")[0]
        assert alias.lower() in joins
        assert dims["product"].split(".")[0] == alias
