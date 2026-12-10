"""A measure's column reads the table its DAX names (measure_column_binding.py).

In a metric view a bare name resolves to the dimension of that name before the source's
column. A view that reads a join's key through the join has a dimension ``region:
regions.region``, so a measure filter written ``region IN (...)`` read the dimension table and
lost the fact rows whose code the dimension table lacks. Made-up model: fact ``Sales(region,
func_area, amount)``, dimension tables ``Regions(region, region_name)`` (no code 'X') and
``Funcs(func_area, func_name)``."""

import json
import re
import sqlite3
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.measure_column_binding import (
    bind_measure_columns,
    dax_column_tables,
)
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool

_FACT_SQL = (
    "SELECT region, func_area, SUM(amount) AS amount FROM main.shop.sales "
    "GROUP BY region, func_area"
)
_REGIONS_SQL = "SELECT region, region_name FROM main.shop.regions"
_FUNCS_SQL = "SELECT func_area, func_name FROM main.shop.funcs"
_DAX = {
    "in_list": 'CALCULATE(SUM(Sales[amount]), Sales[region] IN {"X","Y"})',
    "fact_equal": 'CALCULATE(SUM(Sales[amount]), Sales[func_area] = "F1")',
    "dim_key": 'CALCULATE(SUM(Sales[amount]), Regions[region] = "Y")',
    "dim_name": 'CALCULATE(SUM(Sales[amount]), Regions[region_name] = "North")',
    "row_filter": 'SUMX(FILTER(Sales, Sales[region] = "X"), Sales[amount])',
}


def _entry(table, sql):
    return {"table_name": table, "transpiled_sql": sql, "validation_passed": "Yes"}


def _rel(from_table, from_column, to_table, to_column):
    return {
        "from_table": from_table,
        "from_column": from_column,
        "to_table": to_table,
        "to_column": to_column,
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }


@pytest.fixture(scope="module")
def view():
    measures = [
        {
            "measure_name": name,
            "original_name": name,
            "dax_expression": dax,
            "proposed_allocation": "Sales",
        }
        for name, dax in _DAX.items()
    ]
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(measures),
            mquery_json=json.dumps(
                [
                    _entry("Sales", _FACT_SQL),
                    _entry("Regions", _REGIONS_SQL),
                    _entry("Funcs", _FUNCS_SQL),
                ]
            ),
            relationships_json=json.dumps(
                [
                    _rel("Sales", "region", "Regions", "region"),
                    _rel("Sales", "func_area", "Funcs", "func_area"),
                ]
            ),
            config_json="{}",
            catalog="main",
            schema_name="shop",
            use_llm_fallback=False,
        )
    return yaml.safe_load(json.loads(raw)["yaml"]["Sales"])


def _expr(view, name):
    return next(m["expr"] for m in view["measures"] if m["name"] == name)


def _dims(view):
    return {d["name"]: d["expr"] for d in view["dimensions"]}


class TestTheGeneratedView:
    def test_the_key_dimensions_read_the_dimension_tables(self, view):
        # The premise: the dimension of the fact's key name reads the dimension table.
        assert _dims(view)["region"] == "regions.region"
        assert _dims(view)["func_area"] == "funcs.func_area"

    def test_a_filter_on_the_fact_column_reads_source(self, view):
        assert "source.region IN ('X', 'Y')" in _expr(view, "in_list")
        assert "source.region = 'X'" in _expr(view, "row_filter")
        assert "source.func_area = 'F1'" in _expr(view, "fact_equal")

    def test_no_bare_reference_to_a_shadowed_name_is_left(self, view):
        for name in ("in_list", "row_filter", "fact_equal"):
            assert not re.search(r"(?<![\w.])(region|func_area)\b", _expr(view, name))

    def test_a_filter_on_the_dimension_key_reads_the_dimension(self, view):
        assert "regions.region = 'Y'" in _expr(view, "dim_key")
        assert "source.region" not in _expr(view, "dim_key")

    def test_a_column_only_the_dimension_has_is_translated_on_the_dimension(self, view):
        assert "regions.region_name = 'North'" in _expr(view, "dim_name")


# ── End to end on SQLite: the measures' values, read as a metric view resolves names ──


def _sqlite_value(view, name):
    """The measure's grand total, with a bare name resolved as a metric view does: the
    dimension of that name when there is one, else the source's column."""
    dims = _dims(view)
    masked = re.split(r"('(?:[^']|'')*')", _expr(view, name))
    expr = "".join(
        (
            part
            if part.startswith("'")
            else re.sub(
                r"(?<![\w.])([a-z_]\w*)\b(?![.(])",
                lambda m: dims.get(m.group(1), m.group(1)),
                part,
            )
        )
        for part in masked
    )
    joins = " ".join(
        f"LEFT JOIN {j['name']} ON {j['on']}" for j in view.get("joins") or []
    )
    con = sqlite3.connect(":memory:")
    con.executescript("""
        CREATE TABLE sales (region TEXT, func_area TEXT, amount REAL);
        INSERT INTO sales VALUES ('X', 'F1', 10), ('Y', 'F1', 1), ('Z', 'F2', 100);
        CREATE TABLE regions (region TEXT, region_name TEXT);
        INSERT INTO regions VALUES ('Y', 'North'), ('Z', 'South');
        CREATE TABLE funcs (func_area TEXT, func_name TEXT);
        INSERT INTO funcs VALUES ('F2', 'Two');
        """)
    try:
        return con.execute(f"SELECT {expr} FROM sales AS source {joins}").fetchone()[0]
    finally:
        con.close()


class TestValues:
    def test_fact_rows_missing_from_the_dimension_are_counted(self, view):
        # 'X' is in no Regions row: Power BI filters Sales[region] and counts it.
        assert _sqlite_value(view, "in_list") == 11
        assert _sqlite_value(view, "row_filter") == 10
        # 'F1' is in no Funcs row.
        assert _sqlite_value(view, "fact_equal") == 11

    def test_the_old_bare_filter_lost_them(self, view):
        # What the view used to say: the bare name read the dimension of that name.
        broken = {
            **view,
            "measures": [
                {
                    "name": "m",
                    "expr": ("SUM(source.amount) FILTER (WHERE region IN ('X', 'Y'))"),
                }
            ],
        }
        assert _sqlite_value(broken, "m") == 1

    def test_a_dimension_filter_reads_the_dimension(self, view):
        assert _sqlite_value(view, "dim_key") == 1
        assert _sqlite_value(view, "dim_name") == 1


# ── The rule on its own ──


def _spec(dimensions, joins=None, fact_columns=("region", "amount")):
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="main.shop.sales",
        view_name="sales",
        comment="",
        joins=(
            joins
            if joins is not None
            else [
                {
                    "name": "regions",
                    "source": "main.shop.regions",
                    "on": "source.region = regions.region",
                    "_pbi_table": "Regions",
                }
            ]
        ),
        dimensions=dimensions,
        measures=[],
        untranslatable=[],
        fact_columns=list(fact_columns),
    )


def _measure(sql, dax):
    return TranslationResult(
        measure_name="m",
        original_name="M",
        dax_expression=dax,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        confidence="high",
        category="dax",
    )


_THROUGH = [{"name": "region", "expr": "regions.region"}]


class TestBindMeasureColumns:
    @pytest.mark.parametrize(
        "sql",
        [
            "SUM(source.amount) FILTER (WHERE region IN ('X'))",
            "SUM(CASE WHEN region = 'X' THEN source.amount END)",
            "SUM(CASE WHEN `region` = 'X' THEN source.amount END)",
        ],
    )
    def test_a_shadowed_fact_column_is_qualified(self, sql):
        m = _measure(sql, 'CALCULATE(SUM(Sales[amount]), Sales[region] = "X")')
        assert bind_measure_columns(_spec(list(_THROUGH)), [m]) == ["m"]
        assert "source.region" in m.sql_expr
        assert not re.search(r"(?<![\w.`])`?region\b", m.sql_expr)

    def test_a_name_no_dimension_shadows_is_left(self):
        sql = "SUM(source.amount) FILTER (WHERE region IN ('X'))"
        m = _measure(sql, 'CALCULATE(SUM(Sales[amount]), Sales[region] = "X")')
        spec = _spec([{"name": "region", "expr": "source.region"}])
        assert bind_measure_columns(spec, [m]) == []
        assert m.sql_expr == sql

    def test_strings_measure_calls_and_casts_are_not_columns(self):
        sql = (
            "CASE WHEN source.x = 'region' THEN MEASURE(region) END + CAST(1 AS region)"
        )
        m = _measure(sql, "[Region]")
        bind_measure_columns(_spec(list(_THROUGH)), [m])
        assert m.sql_expr == sql

    def test_a_name_the_fact_does_not_have_is_left(self):
        dims = [{"name": "region_name", "expr": "regions.region_name"}]
        sql = "SUM(source.amount) FILTER (WHERE region_name = 'North')"
        m = _measure(sql, "SUM(Sales[amount])")
        bind_measure_columns(_spec(dims), [m])
        assert m.sql_expr == sql

    def test_a_dimension_tables_column_reads_the_join(self):
        m = _measure(
            "SUM(CASE WHEN source.region = 'X' THEN source.amount END)",
            'CALCULATE(SUM(Sales[amount]), Regions[region] = "X")',
        )
        bind_measure_columns(_spec(list(_THROUGH)), [m])
        assert (
            m.sql_expr == "SUM(CASE WHEN regions.region = 'X' THEN source.amount END)"
        )

    def test_a_column_named_on_both_tables_stays_on_the_fact(self):
        m = _measure(
            "SUM(CASE WHEN source.region = 'X' THEN source.amount END)",
            'CALCULATE(SUM(Sales[amount]), Regions[region] = "X", Sales[region] <> "")',
        )
        bind_measure_columns(_spec(list(_THROUGH)), [m])
        assert "source.region" in m.sql_expr

    def test_no_join_to_the_table_leaves_the_reference(self):
        m = _measure(
            "SUM(CASE WHEN source.region = 'X' THEN source.amount END)",
            'CALCULATE(SUM(Sales[amount]), Regions[region] = "X")',
        )
        bind_measure_columns(_spec([], joins=[]), [m])
        assert "source.region" in m.sql_expr

    def test_a_column_a_source_query_adds_stays_on_the_source(self):
        spec = _spec(list(_THROUGH))
        spec.derived_source_columns = ["region"]
        m = _measure(
            "SUM(CASE WHEN source.region = 'X' THEN source.amount END)",
            'CALCULATE(SUM(Sales[amount]), Regions[region] = "X")',
        )
        bind_measure_columns(spec, [m])
        assert "source.region" in m.sql_expr

    def test_quoted_dax_table_names(self):
        assert dax_column_tables("CALCULATE([M], 'Sales Fact'[Region] = 1)") == {
            "m": {""},
            "region": {"sales fact"},
        }
