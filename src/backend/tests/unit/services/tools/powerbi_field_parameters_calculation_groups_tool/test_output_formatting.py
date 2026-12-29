"""Markdown and JSON output, SQL escaping and DAX-to-SQL function word boundaries."""

import json

import pytest

from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
    PowerBIFieldParametersCalculationGroupsTool,
)

from .support import DS_ID, WS_ID, make_tool


class TestFormatMarkdownOutput:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def _make_fp(self, name, items):
        return {
            "name": name,
            "items": items,
            "associated_measure": None,
            "measure_expression": None,
        }

    def _make_cg(self, name, precedence, items):
        return {
            "name": name,
            "precedence": precedence,
            "items": [
                {"name": n, "expression": e, "ordinal": i}
                for i, (n, e) in enumerate(items)
            ],
        }

    def test_header_included(self):
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], [], "main", "default", True, True
        )
        assert "Field Parameters" in result or "Power BI" in result

    def test_workspace_and_dataset_shown(self):
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], [], "main", "default", True, True
        )
        assert WS_ID in result
        assert DS_ID in result

    def test_field_parameter_shown(self):
        fp = self._make_fp(
            "Measure Selector",
            [
                {
                    "ordinal": 0,
                    "label": "Revenue",
                    "source_table": "Sales",
                    "source_measure": "Total Revenue",
                },
            ],
        )
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [fp], [], [], "main", "default", True, True
        )
        assert "Measure Selector" in result
        assert "Revenue" in result

    def test_calculation_group_shown(self):
        cg = self._make_cg(
            "Time Calc",
            1,
            [("YTD", "CALCULATE(SELECTEDMEASURE(), DATESYTD('Date'[Date]))")],
        )
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [cg], [], "main", "default", True, True
        )
        assert "Time Calc" in result
        assert "YTD" in result

    def test_sql_metadata_table_included(self):
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], [], "main", "default", True, True
        )
        assert "CREATE TABLE" in result or "sql" in result.lower()

    def test_no_sql_when_disabled(self):
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], [], "main", "default", True, False
        )
        # When include_metadata_tables=False, no CREATE TABLE
        assert "CREATE TABLE" not in result

    def test_counts_shown_in_header(self):
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], [], "main", "default", True, True
        )
        assert "0" in result  # 0 field params, 0 calc groups

    def test_referenced_measures_shown(self):
        measures = [
            {
                "name": "Total Revenue",
                "table": "Sales",
                "expression": "SUM(Sales[Amount])",
            }
        ]
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], measures, "main", "default", True, True
        )
        assert "Total Revenue" in result

    def test_measure_without_expression_shows_placeholder(self):
        measures = [{"name": "Missing Measure", "table": "Sales", "expression": None}]
        result = self.tool._format_markdown_output(
            WS_ID, DS_ID, [], [], measures, "main", "default", True, True
        )
        assert "not found" in result.lower() or "Missing Measure" in result


class TestFormatJsonOutput:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def test_returns_valid_json(self):
        result = self.tool._format_json_output(
            WS_ID, DS_ID, [], [], [], "main", "default"
        )
        parsed = json.loads(result)
        assert isinstance(parsed, dict)

    def test_contains_workspace_and_dataset(self):
        result = self.tool._format_json_output(
            WS_ID, DS_ID, [], [], [], "main", "default"
        )
        parsed = json.loads(result)
        assert parsed.get("workspace_id") == WS_ID
        assert parsed.get("dataset_id") == DS_ID

    def test_field_parameters_in_output(self):
        fp = {
            "name": "Selector",
            "items": [
                {
                    "ordinal": 0,
                    "label": "Revenue",
                    "source_table": "Sales",
                    "source_measure": "Revenue",
                }
            ],
            "associated_measure": None,
            "measure_expression": None,
        }
        result = self.tool._format_json_output(
            WS_ID, DS_ID, [fp], [], [], "main", "default"
        )
        parsed = json.loads(result)
        assert len(parsed["field_parameters"]) == 1

    def test_calculation_groups_in_output(self):
        cg = {
            "name": "Time Calc",
            "precedence": 1,
            "items": [{"name": "YTD", "expression": "CALCULATE(...)"}],
        }
        result = self.tool._format_json_output(
            WS_ID, DS_ID, [], [cg], [], "main", "default"
        )
        parsed = json.loads(result)
        assert len(parsed["calculation_groups"]) == 1


class TestSqlOutputEscaping:
    """SEC ext-#1: the output_format='sql' path must escape PBI-sourced string
    literals (the markdown path already did; the SQL path previously did not)."""

    def _malicious(self):
        # a field-parameter label crafted to break out of the VALUES literal
        return [
            {
                "name": "Sel",
                "items": [
                    {
                        "label": "x'), ('evil",
                        "source_table": "t",
                        "source_measure": "m",
                        "ordinal": 0,
                    }
                ],
            }
        ]

    def test_field_param_label_is_escaped(self):
        tool = make_tool()
        out = tool._format_sql_output(self._malicious(), [], [], "main", "default")
        # the single quote must be escaped, not left to break out
        assert "x\\'), (\\'evil" in out
        assert "'x'), ('evil'" not in out  # the raw breakout must NOT appear

    def test_module_helpers_escape(self):
        from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
            _sql_int,
            _sql_lit,
        )

        assert _sql_lit("a'b") == "'a\\'b'"
        assert _sql_int("7") == 7 and _sql_int("nope", 3) == 3

    def test_the_markdown_sql_escapes_values_and_quotes_its_target(self):
        groups = [
            {
                "name": "G'1",
                "precedence": 2,
                "items": [{"name": "I", "ordinal": 0, "expression": "x\n'y'"}],
            }
        ]
        out = make_tool()._format_markdown_output(
            "ws", "ds", self._malicious(), groups, [], "my-cat", "sch", False, True
        )
        assert "INSERT INTO `my-cat`.sch._config_field_parameters VALUES" in out
        assert "INSERT INTO `my-cat`.sch._config_calculation_groups VALUES" in out
        assert "('Sel', 'x\\'), (\\'evil', 't', 'm', 0, CURRENT_TIMESTAMP())" in out
        assert "('G\\'1', 'I', 'x\\n\\'y\\'', 2, 0, CURRENT_TIMESTAMP())" in out


class TestDaxToSqlFunctionWordBoundaries:
    """Function-name rules must not match the tail of a longer function name."""

    @pytest.fixture
    def tool(self):
        return PowerBIFieldParametersCalculationGroupsTool()

    def test_distinctcount_becomes_count_distinct(self, tool):
        out = tool._translate_dax_to_sql_simple("DISTINCTCOUNT(Sales[Id])", "Sales")
        assert out == "COUNT(DISTINCT Id)"

    def test_plain_count_still_becomes_count(self, tool):
        out = tool._translate_dax_to_sql_simple("COUNT(Sales[Id])", "Sales")
        assert out == "COUNT(Id)"

    def test_distinctcount_not_mangled_inside_expression(self, tool):
        out = tool._translate_dax_to_sql_simple(
            "DIVIDE(DISTINCTCOUNT(Sales[Id]), COUNT(Sales[Id]))", "Sales"
        )
        assert out == "(COUNT(DISTINCT Id)) / NULLIF(COUNT(Id), 0)"

    def test_divide_with_call_arguments_keeps_parentheses(self, tool):
        out = tool._translate_dax_to_sql_simple(
            "DIVIDE(SUM(Sales[a]), SUM(Sales[b]))", "Sales"
        )
        assert out == "(SUM(a)) / NULLIF(SUM(b), 0)"
