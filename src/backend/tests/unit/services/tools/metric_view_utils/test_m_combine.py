"""A table that Table.Combine-s other queries of the model is read as their SQL union, or
refused with the member step that stops it. Made-up model: a planning table over an
actuals query and a budget query."""

import json
from unittest.mock import AsyncMock, patch

from src.services.tools.metric_view_utils.m_combine import (
    m_parameter_values,
    read_combined_table,
)
from src.services.tools.metric_view_utils.mquery_handoff import build_ucmv_mquery
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser

ACTUALS = """let
    Source = Value.NativeQuery(Mesh, "SELECT period, region, version, SUM(amount) AS amount FROM shop.plan.actuals GROUP BY ALL", null, [EnableFolding=true]),
    #"Kept First Rows" = Table.FirstN(Source, RowLimit),
    Result = if RowLimit > 0 then #"Kept First Rows" else Source,
    #"Added Custom" = Table.AddColumn(Result, "Origin", each "actuals")
in
    #"Added Custom\""""
BUDGET = """let
    Source = Value.NativeQuery(Mesh, "-- budget per kind#(lf)SELECT period, region, version, SUM(CASE WHEN kind = 'a' THEN amount END) AS Goods, SUM(CASE WHEN kind = 'b' THEN amount END) AS Services, 'budget' AS Origin FROM shop.plan.budget GROUP BY ALL", null, [EnableFolding=true]),
    Unpivoted = Table.UnpivotOtherColumns(Source, {"period", "region", "version", "Origin"}, "line", "amount")
in
    Unpivoted"""
PLANNING = """let
    Source = Table.Combine({actuals_query, #"budget query"}),
    #"Filtered Rows" = Table.SelectRows(Source, each [region] <> "XX")
in
    #"Filtered Rows\""""
EXPRESSIONS = {
    "actuals_query": ACTUALS,
    "budget query": BUDGET,
    "RowLimit": 'null meta [IsParameterQuery=true, Type="Number", IsParameterQueryRequired=true]',
    "Mesh": 'let Source = Databricks.Catalogs("example.com", "/sql/1.0/x", []) in Source',
}
COLUMNS = [
    {"name": "period", "dataType": "Int64"},
    {"name": "region", "dataType": "String"},
    {"name": "version", "dataType": "String"},
    {"name": "amount", "dataType": "Double"},
    {"name": "Origin", "dataType": "String"},
    {"name": "line", "dataType": "String"},
]


def test_parameter_values_of_every_kind():
    values = m_parameter_values(
        {
            "Text": '"V1" meta [IsParameterQuery=true, Type="Text"]',
            "Limit": '10 meta [IsParameterQuery=true, Type="Number"]',
            "Empty": "null meta [IsParameterQuery=true]",
            "Query": "let Source = 1 in Source",
        }
    )
    assert values == {"Text": "V1", "Limit": 10.0, "Empty": None}


class TestReadCombinedTable:
    def test_the_union_of_the_members_with_the_tables_own_filter(self):
        read = read_combined_table(PLANNING, EXPRESSIONS, COLUMNS)
        assert read is not None and read.reason == ""
        assert read.members == ("actuals_query", "budget query")
        sql = read.sql
        assert sql.count("\nUNION ALL\n") == 1
        assert "'actuals' AS `Origin`" in sql
        assert "NULL AS `line`" in sql  # the actuals query has no line: M fills null
        assert (
            "UNPIVOT EXCLUDE NULLS (`amount` FOR `line` IN (`Goods`, `Services`))"
            in sql
        )
        assert (
            "-- budget per kind" not in sql
        )  # a leading comment does not hide the SELECT
        assert sql.rstrip().endswith(") AS _combined")
        assert "WHERE (NOT COALESCE(typeof(`region`) = 'string'" in sql
        # Text columns of the model are text in the view, as Power BI loads them.
        assert "CAST(`version` AS STRING) AS `version`" in sql
        assert "CAST(`period` AS STRING)" not in sql
        assert any("RowLimit is null" in note for note in read.notes)

    def test_a_member_step_that_is_not_reproduced_is_the_reason(self):
        exprs = dict(EXPRESSIONS)
        exprs["budget query"] = BUDGET.replace(
            'Table.UnpivotOtherColumns(Source, {"period", "region", "version", "Origin"}, "line", "amount")',
            'Table.Group(Source, {"period"}, {})',
        )
        read = read_combined_table(PLANNING, exprs, COLUMNS)
        assert read is not None and read.sql is None
        assert read.reason.startswith(
            "Table.Combine member budget query: step 'Unpivoted' (Table.Group)"
        )

    def test_a_member_the_extract_does_not_carry_is_the_reason(self):
        exprs = {k: v for k, v in EXPRESSIONS.items() if k != "budget query"}
        read = read_combined_table(PLANNING, exprs, COLUMNS)
        assert read is not None and read.sql is None
        assert "budget query is not a query the model extract carries" in read.reason

    def test_a_combine_of_the_tables_own_steps_is_not_this_reader(self):
        local = 'let Source = Sql.Database("h", "d"), Added = Table.Combine({Source, Source}) in Added'
        assert read_combined_table(local, EXPRESSIONS) is None
        typed = "let Source = Table.Combine({actuals_query, Table.FromRows({{1}})}) in Source"
        assert read_combined_table(typed, EXPRESSIONS) is None
        assert read_combined_table(ACTUALS, EXPRESSIONS) is None


class TestHandoff:
    def _entries(self, expressions=EXPRESSIONS, warnings=None):
        admin = {"Planning": {"mquery_expression": PLANNING, "columns": COLUMNS}}
        return build_ucmv_mquery(admin, expressions, warnings)

    def test_the_entry_carries_the_union_and_the_parser_makes_it_the_source(self):
        warnings: list[str] = []
        entries = self._entries(warnings=warnings)
        assert entries[0]["whole_source"] is True
        assert "read as the UNION ALL" in warnings[0] and "RowLimit" in warnings[0]
        info = MQueryParser().parse_json(entries)["Planning"]
        assert info.native_query_sql == entries[0]["transpiled_sql"]
        assert info.static_filters == []  # the members' WHEREs are not the view's
        assert info.raw_transpiled_sql.startswith("CREATE VIEW combined_source AS\n")
        assert {a["name"]: a["source_col"] for a in info.aggregate_columns} == {
            "amount": "amount"
        }

    def test_a_refused_table_ships_its_m_and_the_reason(self):
        exprs = {k: v for k, v in EXPRESSIONS.items() if k != "budget query"}
        entries = self._entries(exprs)
        assert "whole_source" not in entries[0]
        assert entries[0]["transpiled_sql"].startswith("let")
        info = MQueryParser().parse_json(entries)["Planning"]
        assert (
            "budget query is not a query the model extract carries"
            in info.source_refusal
        )

    def test_a_whole_source_that_is_not_one_read_only_select_is_not_trusted(self):
        entry = {
            "table_name": "T",
            "transpiled_sql": "SELECT a FROM c.s.t; DROP TABLE c.s.t",
            "validation_passed": "Yes",
            "whole_source": True,
        }
        info = MQueryParser().parse_json([entry])["T"]
        assert info.native_query_sql == ""


def _generate(entries, config):
    from src.services.tools.uc_metric_view_generator_tool import (
        UCMetricViewGeneratorTool,
    )

    measures = [
        {
            "measure_name": "plan_total",
            "original_name": "Plan Total",
            "dax_expression": "SUM(Planning[amount])",
            "proposed_allocation": "Planning",
        },
        {
            "measure_name": "plan_actual",
            "original_name": "Plan Actual",
            "dax_expression": 'CALCULATE(SUM(Planning[amount]), Planning[version] = "0000")',
            "proposed_allocation": "Planning",
        },
    ]
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(measures),
            mquery_json=json.dumps(entries),
            relationships_json="[]",
            config_json=json.dumps(config),
            catalog="main",
            schema_name="scratch",
            use_llm_fallback=False,
        )
    return json.loads(raw)


class TestGenerator:
    def test_read_mode_puts_the_union_in_the_source_view(self):
        entries = build_ucmv_mquery(
            {"Planning": {"mquery_expression": PLANNING, "columns": COLUMNS}},
            EXPRESSIONS,
        )
        answer = _generate(entries, {"read_from_source_layer": True})
        assert answer["stats"]["Planning"]["translated"] == 3
        ddl = answer["source_layer_ddl"]["Planning"]["ddl"]
        assert "UNION ALL" in ddl and "UNPIVOT EXCLUDE NULLS" in ddl
        yaml = answer["yaml"]["Planning"]
        assert "source: main.scratch.src_planning" in yaml
        assert "source.version = '0000'" in yaml

    def test_without_the_source_layer_the_view_inlines_the_union(self):
        entries = build_ucmv_mquery(
            {"Planning": {"mquery_expression": PLANNING, "columns": COLUMNS}},
            EXPRESSIONS,
        )
        yaml = _generate(entries, {})["yaml"]["Planning"]
        assert "source: |-" in yaml and "UNION ALL" in yaml

    def test_measures_on_a_refused_table_carry_the_member_reason(self):
        exprs = {k: v for k, v in EXPRESSIONS.items() if k != "budget query"}
        entries = build_ucmv_mquery(
            {"Planning": {"mquery_expression": PLANNING, "columns": COLUMNS}}, exprs
        )
        answer = _generate(entries, {})
        reasons = " ".join(
            str(item.get("skip_reason") or "")
            for item in answer["untranslatable_items"]
        )
        assert "budget query is not a query the model extract carries" in reasons
