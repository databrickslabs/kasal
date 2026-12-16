"""Field parameters / calculation groups / measures from TMDL written with fences.

A Fabric getDefinition writes a multi-line expression between three backticks
(``source = ```\\n...\\n````). The tool missed such a field parameter entirely and
kept the fences in calculation item expressions, which then showed as nested
fences in the markdown and as SQL inserts starting with three backticks.
"""

import base64

from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
    PowerBIFieldParametersCalculationGroupsTool as FP,
)

FENCE = "```"

FIELD_PARAMETER = (
    "table Dynamic_Dim_Selector\n"
    "\tlineageTag: 1d688588\n\n"
    "\tcolumn Dynamic_Dim_Selector\n"
    "\t\tsummarizeBy: none\n\n"
    "\tpartition Dynamic_Dim_Selector = calculated\n"
    "\t\tmode: import\n"
    f"\t\tsource = {FENCE}\n"
    "\t\t\t\t{\n"
    "\t\t\t\t    (\"Region\", NAMEOF('Dim_Region'[region]), 0),\n"
    "\t\t\t\t    (\"BU\", NAMEOF('C_Dim_Geography'[business_unit]), 1),\n"
    '\t\t\t\t    ("Plant", NAMEOF(Dim_Plant[plant]), 2)\n'
    "\t\t\t\t    \n"
    "\t\t\t\t}\n"
    f"\t\t\t\t{FENCE}\n\n"
    "\tannotation PBI_Id = ad30634f\n"
)

CALC_GROUP = (
    "table 'Calculation_Table BP New'\n"
    "\tcalculationGroup\n"
    "\t\tprecedence: 4\n\n"
    f"\t\tcalculationItem 'Overhead per UC' = {FENCE}\n"
    "\t\t\t\t\n"
    "\t\t\t\tVAR a = [Overhead]\n"
    "\t\t\t\tRETURN\n"
    "\t\t\t\t    DIVIDE ( a, [Vol] )\n"
    f"\t\t\t\t{FENCE}\n\n"
    "\t\tcalculationItem Plain = SELECTEDMEASURE()\n"
)

MEASURES = (
    "table Sales\n"
    f"\tmeasure 'Total (fenced)' = {FENCE}\n"
    "\t\t\tVAR x = SUM ( Sales[Amount] )\n"
    "\t\t\tRETURN x\n"
    f"\t\t\t{FENCE}\n"
    "\t\tformatString: 0\n"
)


def _part(name: str, text: str) -> dict:
    return {
        "path": f"definition/tables/{name}.tmdl",
        "payload": base64.b64encode(text.encode()).decode(),
    }


def test_fenced_field_parameter_source_is_found():
    fps = FP()._parse_field_parameters([_part("d", FIELD_PARAMETER)])
    assert len(fps) == 1
    items = fps[0]["items"]
    assert [i["label"] for i in items] == ["Region", "BU", "Plant"]
    assert items[1]["source_table"] == "C_Dim_Geography"
    assert items[1]["source_measure"] == "business_unit"
    assert items[2]["source_table"] == "Dim_Plant"


def test_fenced_calculation_item_expression_has_no_fence():
    cgs = FP()._parse_calculation_groups([_part("c", CALC_GROUP)])
    assert cgs[0]["precedence"] == 4
    items = {i["name"]: i["expression"] for i in cgs[0]["items"]}
    assert set(items) == {"Overhead per UC", "Plain"}
    assert FENCE not in items["Overhead per UC"]
    assert items["Overhead per UC"].startswith("VAR a = [Overhead]")
    assert items["Plain"] == "SELECTEDMEASURE()"


def test_fenced_measure_expression_has_no_fence():
    measures = FP()._parse_all_measures([_part("s", MEASURES)])
    expr = measures["Total (fenced)"]["expression"]
    assert FENCE not in expr
    assert expr.startswith("VAR x = SUM ( Sales[Amount] )")
    assert "formatString" not in expr


def test_outputs_of_a_fenced_calculation_group_carry_no_stray_fence():
    tool = FP()
    cgs = tool._parse_calculation_groups([_part("c", CALC_GROUP)])
    sql = tool._format_sql_output([], cgs, [], "cat", "sch")
    assert FENCE not in sql
    md = tool._format_markdown_output("w", "d", [], cgs, [], "cat", "sch", True, True)
    # each item is one ```dax block: fences come in open/close pairs, never nested
    assert "```dax\n```" not in md
    assert md.count(FENCE) % 2 == 0
