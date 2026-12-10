"""The dimension tables a metric view joins (dimension_tables.py): their visible columns as
dimensions, the join key read through the join, and join keys of different types.

Small made-up models, run through the generator offline (JSON input, no LLM)."""

import json
from unittest.mock import AsyncMock, patch

import yaml

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dimension_tables import (
    DEFAULT_MAX_COLUMNS,
    JoinedTable,
    align_join_key_types,
    empty_member_notes,
    joined_tables,
    max_table_columns,
    table_columns,
)
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool

_SALES = "main.shop.fact_sales"


def _generate(mquery, relationships, measures, config=None, **extra):
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(measures),
            mquery_json=json.dumps(mquery),
            relationships_json=json.dumps(relationships),
            config_json=json.dumps(config or {}),
            catalog="main",
            schema_name="shop",
            use_llm_fallback=False,
            **extra,
        )
    return json.loads(raw)


def _view(answer, table="Fact_Sales"):
    return yaml.safe_load(answer["yaml"][table])


def _dims(view):
    return {d["name"]: d["expr"] for d in view.get("dimensions") or []}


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


def _entry(table, sql):
    return {"table_name": table, "transpiled_sql": sql, "validation_passed": "Yes"}


_FACT_SQL = (
    f"SELECT order_key, customer_key, region, SUM(amount) AS amount FROM {_SALES} "
    "GROUP BY order_key, customer_key, region"
)
_CUSTOMER_SQL = (
    "SELECT customer_key, customer_name, segment, region, "
    "upper(c_flag) AS flag_label FROM main.shop.dim_customer"
)
_MEASURES = [
    {
        "measure_name": "total_amount",
        "original_name": "Total Amount",
        "dax_expression": "SUM(Fact_Sales[amount])",
        "proposed_allocation": "Fact_Sales",
    }
]


def _customer_model(config=None):
    return _generate(
        [_entry("Fact_Sales", _FACT_SQL), _entry("Dim_Customer", _CUSTOMER_SQL)],
        [_rel("Fact_Sales", "customer_key", "Dim_Customer", "customer_key")],
        _MEASURES,
        config,
    )


class TestColumnsOfAJoinedDimensionTable:
    def test_the_visible_columns_become_dimensions_through_the_join(self):
        dims = _dims(_view(_customer_model()))
        assert dims["customer_name"] == "dim_customer.customer_name"
        assert dims["segment"] == "dim_customer.segment"

    def test_a_column_the_query_computes_is_not_one(self):
        # The join reads the physical table, which has no flag_label.
        assert "flag_label" not in _dims(_view(_customer_model()))

    def test_the_join_key_of_the_dimension_is_not_a_second_dimension(self):
        exprs = list(_dims(_view(_customer_model())).values())
        assert exprs.count("dim_customer.customer_key") <= 1

    def test_a_name_the_fact_has_is_prefixed_with_the_table(self):
        dims = _dims(_view(_customer_model()))
        assert dims["dim_customer_region"] == "dim_customer.region"

    def test_a_hidden_column_is_left_out(self):
        config = {"dimension_exclusions": {"Dim_Customer": ["Segment"]}}
        dims = _dims(_view(_customer_model(config)))
        assert "segment" not in dims
        assert "customer_name" in dims

    def test_the_cap_keeps_the_first_columns_and_says_so(self):
        view = _view(_customer_model({"max_dimension_table_columns": 1}))
        dims = _dims(view)
        assert "customer_name" in dims and "segment" not in dims
        assert "max_dimension_table_columns" in view["comment"]

    def test_a_cap_of_zero_adds_no_column(self):
        dims = _dims(_view(_customer_model({"max_dimension_table_columns": 0})))
        assert not any(
            e.startswith("dim_customer.") and n != "customer_key"
            for n, e in dims.items()
        )

    def test_the_cap_setting_reads_like_an_option(self):
        assert max_table_columns({}) == DEFAULT_MAX_COLUMNS
        assert max_table_columns({"max_dimension_table_columns": "5"}) == 5
        assert max_table_columns({"max_dimension_table_columns": "many"}) == 30
        assert max_table_columns({"max_dimension_table_columns": -1}) == 30


class TestTheKeyIsReadThroughTheJoin:
    def test_the_facts_key_dimension_reads_the_dimension_column(self):
        dims = _dims(_view(_customer_model()))
        assert dims["customer_key"] == "dim_customer.customer_key"

    def test_kept_on_the_fact_when_only_the_facts_key_is_visible(self):
        config = {"dimension_exclusions": {"Dim_Customer": ["customer_key"]}}
        dims = _dims(_view(_customer_model(config)))
        assert dims.get("customer_key", "source.customer_key") != (
            "dim_customer.customer_key"
        )


class TestColumnsOfATable:
    def test_select_order_and_as_is_columns_only(self):
        info = TableInfo(
            "Dim_Customer", "main.shop.dim_customer", [], [], [], False, _CUSTOMER_SQL
        )
        assert table_columns(info, None, read_mode=False) == [
            "customer_key",
            "customer_name",
            "segment",
            "region",
        ]

    def test_read_mode_takes_every_output_column_and_the_real_ones_first(self):
        info = TableInfo("Dim_Customer", "", [], [], [], False, _CUSTOMER_SQL)
        assert table_columns(info, None, read_mode=True)[-1] == "flag_label"
        assert table_columns(info, ["Code", "Name"], read_mode=True) == ["Code", "Name"]

    def test_an_unknown_select_list_falls_back_to_the_group_by(self):
        info = TableInfo("T", "", [], ["a"], [], False, "SELECT * FROM t")
        assert table_columns(info, None, read_mode=False) == ["a"]


def _company_spec():
    return MetricViewSpec(
        fact_table_key="Fact_Ledger",
        source_table="main.fin.fact_ledger",
        view_name="ledger",
        comment="",
        joins=[
            {
                "name": "dim_company",
                "source": "main.fin.dim_company",
                "join_on": "source.comp_code = dim_company.comp_code",
                "_pbi_table": "Dim_Company",
            }
        ],
        dimensions=[],
        measures=[],
        untranslatable=[],
    )


class TestJoinKeysOfDifferentTypes:
    def test_a_number_and_a_text_key_are_compared_as_numbers(self):
        spec = _company_spec()
        joined = joined_tables(spec, {}, ["Dim_Company"])
        types = {
            "Fact_Ledger": {"comp_code": "int"},
            "Dim_Company": {"comp_code": "string"},
        }
        notes = align_join_key_types(spec, joined, types)
        assert spec.joins[0]["join_on"] == (
            "source.comp_code = TRY_CAST(dim_company.comp_code AS INT)"
        )
        assert "'0572' matches 572" in notes[0]

    def test_a_text_fact_key_is_cast_to_the_dimensions_number(self):
        spec = _company_spec()
        joined = [JoinedTable("dim_company", "Dim_Company", "comp_code", "comp_code")]
        types = {
            "Fact_Ledger": {"comp_code": "varchar(4)"},
            "Dim_Company": {"comp_code": "decimal(10,0)"},
        }
        align_join_key_types(spec, joined, types)
        assert spec.joins[0]["join_on"] == (
            "TRY_CAST(source.comp_code AS DECIMAL(10,0)) = dim_company.comp_code"
        )

    def test_keys_of_one_type_or_unknown_types_are_left_as_they_are(self):
        for types in (
            {
                "Fact_Ledger": {"comp_code": "int"},
                "Dim_Company": {"comp_code": "bigint"},
            },
            {"Fact_Ledger": {"comp_code": "int"}},
            {},
        ):
            spec = _company_spec()
            joined = joined_tables(spec, {}, ["Dim_Company"])
            assert align_join_key_types(spec, joined, types) == []
            assert (
                spec.joins[0]["join_on"] == "source.comp_code = dim_company.comp_code"
            )

    def test_the_configured_column_types_reach_the_view(self):
        mquery = [
            _entry(
                "Fact_Ledger",
                "SELECT comp_code, SUM(amount) AS amount FROM main.fin.fact_ledger "
                "GROUP BY comp_code",
            ),
            _entry(
                "Dim_Company", "SELECT comp_code, comp_name FROM main.fin.dim_company"
            ),
        ]
        measures = [
            {
                "measure_name": "total",
                "original_name": "Total",
                "dax_expression": "SUM(Fact_Ledger[amount])",
                "proposed_allocation": "Fact_Ledger",
            }
        ]
        config = {
            "column_types": {
                "Fact_Ledger": {"comp_code": "INT"},
                "Dim_Company": {"comp_code": "STRING"},
            }
        }
        answer = _generate(
            mquery,
            [_rel("Fact_Ledger", "comp_code", "Dim_Company", "comp_code")],
            measures,
            config,
        )
        view = _view(answer, "Fact_Ledger")
        assert view["joins"][0]["on"] == (
            "source.comp_code = TRY_CAST(dim_company.comp_code AS INT)"
        )
        assert "compared as numbers" in view["comment"]
        # The group the report shows is the dimension's code ('0572'), read through the join.
        assert _dims(view)["comp_code"] == "dim_company.comp_code"


class TestWindowsAreUnchanged:
    def test_a_calendar_period_column_does_not_become_the_prior_year_key(self):
        mquery = [
            _entry(
                "Fact_Sales",
                f"SELECT order_date, SUM(amount) AS amount FROM {_SALES} GROUP BY order_date",
            ),
            _entry(
                "Dim_Calendar",
                "SELECT date, year, year_month FROM main.shop.dim_calendar",
            ),
        ]
        measures = _MEASURES + [
            {
                "measure_name": "total_amount_py",
                "original_name": "Total Amount PY",
                "dax_expression": (
                    "CALCULATE([Total Amount], SAMEPERIODLASTYEAR(Dim_Calendar[date]))"
                ),
                "proposed_allocation": "Fact_Sales",
            }
        ]
        answer = _generate(
            mquery,
            [_rel("Fact_Sales", "order_date", "Dim_Calendar", "date")],
            measures,
        )
        view = _view(answer)
        py = next(m for m in view["measures"] if m["name"] == "total_amount_py")
        assert py["window"][0]["order"] == "date_month"
        assert _dims(view)["year_month"] == "dim_calendar.year_month"


class TestReadModeTypes:
    def test_the_source_views_types_decide_the_join(self):
        """Read mode: the loop passes the source views' columns with their types."""
        mquery = [
            _entry(
                "Fact_Ledger",
                "SELECT comp_code, SUM(amount) AS amount FROM main.fin.fact_ledger "
                "GROUP BY comp_code",
            ),
            _entry(
                "Dim_Company", "SELECT comp_code, comp_name FROM main.fin.dim_company"
            ),
        ]
        measures = [
            {
                "measure_name": "total",
                "original_name": "Total",
                "dax_expression": "SUM(Fact_Ledger[amount])",
                "proposed_allocation": "Fact_Ledger",
            }
        ]
        columns = {
            "Fact_Ledger": [
                {"name": "comp_code", "type": "int"},
                {"name": "amount", "type": "double"},
            ],
            "Dim_Company": [
                {"name": "comp_code", "type": "string"},
                {"name": "comp_name", "type": "string"},
            ],
        }
        answer = _generate(
            mquery,
            [_rel("Fact_Ledger", "comp_code", "Dim_Company", "comp_code")],
            measures,
            {"read_from_source_layer": True},
            source_columns_json=json.dumps(columns),
        )
        view = _view(answer, "Fact_Ledger")
        assert view["joins"][0]["on"] == (
            "source.comp_code = TRY_CAST(dim_company.comp_code AS INT)"
        )
        dims = _dims(view)
        assert dims["comp_code"] == "dim_company.comp_code"
        assert dims["comp_name"] == "dim_company.comp_name"


class TestMembersWithoutFactRows:
    """A metric view joins its dimension tables LEFT OUTER from the fact: a member with no
    fact row is no row of the view. Power BI shows it for DIVIDE(a, b, 0) (as 0)."""

    def _spec(self, dax):
        spec = _company_spec()
        spec.measures = [
            TranslationResult(
                measure_name="margin_pct",
                original_name="Margin %",
                sql_expr="1",
                is_translatable=True,
                skip_reason="",
                dax_expression=dax,
                confidence="high",
                category="arithmetic",
            )
        ]
        return spec

    def test_a_divide_with_an_alternate_result_is_stated(self):
        notes = empty_member_notes(
            self._spec("DIVIDE(SUM(F[a]) - SUM(F[b]), CALCULATE(SUM(F[a]), X), 0)")
        )
        assert len(notes) == 1 and "margin_pct" in notes[0]
        assert "LEFT OUTER JOIN" in notes[0]

    def test_a_plain_divide_is_blank_there_as_in_the_view(self):
        assert empty_member_notes(self._spec("DIVIDE(SUM(F[a]), SUM(F[b]))")) == []
