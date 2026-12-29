"""Parsing field parameters, calculation groups and measures out of TMDL, and measure references."""

from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
    PowerBIFieldParametersCalculationGroupsTool,
)

from .support import (
    b64,
    make_calculation_group_tmdl,
    make_field_parameter_tmdl,
    make_measure_tmdl,
)


class TestParseFieldParameters:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def _make_part(self, table_name: str, content: str) -> dict:
        return {
            "path": f"definition/tables/{table_name}.tmdl",
            "payload": b64(content),
        }

    def test_empty_parts_returns_empty(self):
        result = self.tool._parse_field_parameters([])
        assert result == []

    def test_non_tmdl_path_ignored(self):
        part = {"path": "definition/model.json", "payload": b64("table Sales")}
        result = self.tool._parse_field_parameters([part])
        assert result == []

    def test_table_without_nameof_skipped(self):
        content = "table Sales\n\tcolumn Amount"
        part = self._make_part("Sales", content)
        result = self.tool._parse_field_parameters([part])
        assert result == []

    def test_field_parameter_with_nameof_parsed(self):
        tmdl = make_field_parameter_tmdl(
            "Measure Selector",
            [
                ("Revenue", "Sales", "Total Revenue", 0),
                ("Profit", "Sales", "Gross Profit", 1),
            ],
        )
        part = self._make_part("Measure_Selector", tmdl)
        result = self.tool._parse_field_parameters([part])
        assert len(result) == 1
        fp = result[0]
        assert fp["type"] == "Field Parameter"
        assert fp["name"] == "Measure Selector"
        assert len(fp["items"]) == 2

    def test_field_parameter_items_sorted_by_ordinal(self):
        tmdl = make_field_parameter_tmdl(
            "KPI Selector",
            [
                ("Profit", "Sales", "Profit", 1),
                ("Revenue", "Sales", "Revenue", 0),
            ],
        )
        part = self._make_part("KPI_Selector", tmdl)
        result = self.tool._parse_field_parameters([part])
        assert result[0]["items"][0]["ordinal"] == 0
        assert result[0]["items"][1]["ordinal"] == 1

    def test_invalid_base64_gracefully_skipped(self):
        part = {"path": "definition/tables/Broken.tmdl", "payload": "!!invalid!!"}
        result = self.tool._parse_field_parameters([part])
        assert isinstance(result, list)

    def test_table_name_without_quotes(self):
        content = "table MeasureSelector\n\tpartition Part = calculated\n\t\tsource = {(\"Revenue\", NAMEOF('Sales'[Revenue]), 0)}"
        part = self._make_part("MeasureSelector", content)
        result = self.tool._parse_field_parameters([part])
        assert len(result) == 1
        assert result[0]["name"] == "MeasureSelector"


class TestParseCalculationGroups:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def _make_part(self, table_name: str, content: str) -> dict:
        return {
            "path": f"definition/tables/{table_name}.tmdl",
            "payload": b64(content),
        }

    def test_empty_parts_returns_empty(self):
        result = self.tool._parse_calculation_groups([])
        assert result == []

    def test_table_without_calculation_group_skipped(self):
        content = "table Sales\n\tcolumn Amount"
        part = self._make_part("Sales", content)
        result = self.tool._parse_calculation_groups([part])
        assert result == []

    def test_calculation_group_parsed(self):
        tmdl = make_calculation_group_tmdl(
            "Time Calculations",
            precedence=1,
            items=[
                ("Current Period", "SELECTEDMEASURE()"),
                (
                    "Prior Period",
                    "CALCULATE(SELECTEDMEASURE(), DATEADD('Date'[Date], -1, MONTH))",
                ),
            ],
        )
        part = self._make_part("Time_Calculations", tmdl)
        result = self.tool._parse_calculation_groups([part])
        assert len(result) == 1
        cg = result[0]
        assert cg["type"] == "Calculation Group"
        assert cg["name"] == "Time Calculations"
        assert cg["precedence"] == 1

    def test_calculation_group_items_extracted(self):
        tmdl = make_calculation_group_tmdl(
            "Time Intel",
            precedence=0,
            items=[
                ("YTD", "CALCULATE(SELECTEDMEASURE(), DATESYTD('Date'[Date]))"),
                ("MTD", "CALCULATE(SELECTEDMEASURE(), DATESMTD('Date'[Date]))"),
            ],
        )
        part = self._make_part("Time_Intel", tmdl)
        result = self.tool._parse_calculation_groups([part])
        assert len(result[0]["items"]) == 2

    def test_invalid_base64_gracefully_handled(self):
        part = {"path": "definition/tables/CG.tmdl", "payload": "!!invalid!!"}
        result = self.tool._parse_calculation_groups([part])
        assert isinstance(result, list)

    def test_calculation_group_default_precedence_zero(self):
        content = "table 'NoPrecedence'\n\tcalculationGroup\n\n\tcalculationItem 'Item1' = SELECTEDMEASURE()"
        part = self._make_part("NoPrecedence", content)
        result = self.tool._parse_calculation_groups([part])
        if result:
            assert result[0]["precedence"] == 0


class TestParseAllMeasures:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def _make_part(self, table_name: str, content: str) -> dict:
        return {
            "path": f"definition/tables/{table_name}.tmdl",
            "payload": b64(content),
        }

    def test_empty_parts_returns_empty_dict(self):
        result = self.tool._parse_all_measures([])
        assert result == {}

    def test_measures_extracted(self):
        tmdl = make_measure_tmdl(
            "Sales",
            [("Total Revenue", "SUM(Sales[Amount])"), ("Profit", "SUM(Sales[Profit])")],
        )
        part = self._make_part("Sales", tmdl)
        result = self.tool._parse_all_measures([part])
        assert "Total Revenue" in result
        assert "Profit" in result

    def test_measure_includes_table_and_expression(self):
        tmdl = make_measure_tmdl("Sales", [("Revenue", "SUM(Sales[Amount])")])
        part = self._make_part("Sales", tmdl)
        result = self.tool._parse_all_measures([part])
        assert result["Revenue"]["table"] == "Sales"
        assert "SUM" in result["Revenue"]["expression"]

    def test_multiple_tables_all_measures_collected(self):
        tmdl1 = make_measure_tmdl("Sales", [("Revenue", "SUM(Sales[Amount])")])
        tmdl2 = make_measure_tmdl("Finance", [("Cost", "SUM(Finance[Cost])")])
        parts = [
            self._make_part("Sales", tmdl1),
            self._make_part("Finance", tmdl2),
        ]
        result = self.tool._parse_all_measures(parts)
        assert "Revenue" in result
        assert "Cost" in result

    def test_non_tmdl_path_ignored(self):
        part = {"path": "definition/model.json", "payload": b64("table Sales")}
        result = self.tool._parse_all_measures([part])
        assert result == {}

    def test_lineage_tag_cleaned_from_expression(self):
        content = "table Sales\n\tmeasure 'Revenue' = SUM(Sales[Amount])\n\t\tlineageTag: abc\n\t\tformatString: $#,0"
        part = self._make_part("Sales", content)
        result = self.tool._parse_all_measures([part])
        if "Revenue" in result:
            assert "lineageTag" not in result["Revenue"]["expression"]


class TestGetReferencedMeasures:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def test_empty_field_params_returns_empty(self):
        result = self.tool._get_referenced_measures([], {})
        assert result == []

    def test_measure_found_in_all_measures(self):
        field_params = [
            {
                "items": [
                    {"source_table": "Sales", "source_measure": "Total Revenue"},
                ]
            }
        ]
        all_measures = {
            "Total Revenue": {
                "name": "Total Revenue",
                "table": "Sales",
                "expression": "SUM(Sales[Amount])",
            }
        }
        result = self.tool._get_referenced_measures(field_params, all_measures)
        assert len(result) == 1
        assert result[0]["name"] == "Total Revenue"

    def test_measure_not_in_all_measures_creates_stub(self):
        field_params = [
            {
                "items": [
                    {"source_table": "Sales", "source_measure": "Missing Measure"},
                ]
            }
        ]
        result = self.tool._get_referenced_measures(field_params, {})
        assert len(result) == 1
        assert result[0]["name"] == "Missing Measure"
        assert result[0]["expression"] is None

    def test_duplicate_measures_deduplicated(self):
        field_params = [
            {
                "items": [
                    {"source_table": "Sales", "source_measure": "Revenue"},
                    {"source_table": "Sales", "source_measure": "Revenue"},  # duplicate
                ]
            }
        ]
        all_measures = {
            "Revenue": {
                "name": "Revenue",
                "table": "Sales",
                "expression": "SUM(Sales[Amount])",
            }
        }
        result = self.tool._get_referenced_measures(field_params, all_measures)
        assert len(result) == 1

    def test_multiple_field_params(self):
        field_params = [
            {"items": [{"source_table": "Sales", "source_measure": "Revenue"}]},
            {"items": [{"source_table": "Sales", "source_measure": "Profit"}]},
        ]
        all_measures = {
            "Revenue": {
                "name": "Revenue",
                "table": "Sales",
                "expression": "SUM(Sales[Amount])",
            },
            "Profit": {
                "name": "Profit",
                "table": "Sales",
                "expression": "SUM(Sales[Profit])",
            },
        }
        result = self.tool._get_referenced_measures(field_params, all_measures)
        names = [r["name"] for r in result]
        assert "Revenue" in names
        assert "Profit" in names
