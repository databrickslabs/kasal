"""TMDL expressions are read as TMDL defines them: one line, indented below the declaration, or
between three backticks; never with the delimiters or the TMDL indentation. Made-up model."""

import base64

from src.services.powerbi.pipeline_config import (
    parse_tmdl_expressions,
    parse_tmdl_to_admin_tables,
)
from src.services.powerbi.tmdl_text import read_expression, shared_expressions

FENCE = "`" * 3

EXPRESSIONS_TMDL = (
    f"expression actuals_query = {FENCE}\n"
    "\t\tlet\n"
    '\t\t    Source = Value.NativeQuery(Mesh, "SELECT a FROM shop.plan.t", null, [EnableFolding=true]),\n'
    '\t\t    #"Kept First Rows" = Table.FirstN(Source, RowLimit)\n'
    "\t\tin\n"
    '\t\t    #"Kept First Rows"\n'
    "\n"
    f"\t\t{FENCE}\n"
    "\tlineageTag: 0f0f0f0f-0000-0000-0000-000000000001\n"
    "\tqueryGroup: Staging\n"
    "\n"
    "\tannotation PBI_ResultType = Table\n"
    "\n"
    "/// rows kept while developing\n"
    'expression RowLimit = 1000 meta [IsParameterQuery=true, Type="Number", IsParameterQueryRequired=true]\n'
    "\tlineageTag: 0f0f0f0f-0000-0000-0000-000000000002\n"
    "\n"
    "expression 'budget query' =\n"
    "\t\tlet\n"
    "\t\t    Source = 1\n"
    "\t\tin\n"
    "\t\t    Source\n"
    "\tlineageTag: 0f0f0f0f-0000-0000-0000-000000000003\n"
)

TABLE_TMDL = (
    "table Planning\n"
    "\tlineageTag: 0f0f0f0f-0000-0000-0000-000000000004\n"
    "\n"
    f"\tmeasure 'Plan Total' = {FENCE}\n"
    "\t\t\tVAR s = SUM(Planning[amount])\n"
    "\t\t\tRETURN s\n"
    f"\t\t\t{FENCE}\n"
    "\t\tformatString: #,0\n"
    "\n"
    "\tmeasure Rows = COUNTROWS(Planning)\n"
    "\n"
    "\tcolumn amount\n"
    "\t\tdataType: double\n"
    "\n"
    "\tpartition Planning = m\n"
    "\t\tmode: import\n"
    f"\t\tsource = {FENCE}\n"
    "\t\t\t\tlet\n"
    "\t\t\t\t    Source = Table.Combine({actuals_query, #\"budget query\"})\n"
    "\t\t\t\tin\n"
    "\t\t\t\t    Source\n"
    f"\t\t\t\t{FENCE}\n"
    "\n"
    "\tannotation PBI_ResultType = Table\n"
)


def _part(path: str, text: str) -> dict:
    return {"path": path, "payload": base64.b64encode(text.encode()).decode()}


def test_a_fenced_expression_has_no_delimiters_and_no_tmdl_indentation():
    found = shared_expressions(EXPRESSIONS_TMDL)
    assert found["actuals_query"].startswith("let\n    Source = Value.NativeQuery(")
    assert found["actuals_query"].endswith('in\n    #"Kept First Rows"')
    assert FENCE not in found["actuals_query"]
    assert "lineageTag" not in found["actuals_query"]


def test_a_parameter_keeps_its_value_and_an_indented_body_is_dedented():
    found = shared_expressions(EXPRESSIONS_TMDL)
    assert found["RowLimit"].startswith("1000 meta [IsParameterQuery=true")
    assert found["budget query"] == "let\n    Source = 1\nin\n    Source"
    assert set(found) == {"actuals_query", "RowLimit", "budget query"}


def test_the_closing_delimiter_sets_the_left_boundary_and_relative_indentation_stays():
    lines = ["\t\tlet", "\t\t\t  x = 1", "\t\tin x", f"\t{FENCE}", "\tlineageTag: a"]
    value, nxt = read_expression(lines, 0, FENCE, 0)
    assert value == "\tlet\n\t\t  x = 1\n\tin x"
    assert lines[nxt] == "\tlineageTag: a"


def test_the_config_generators_tmdl_readers_strip_the_delimiters():
    expressions = parse_tmdl_expressions(
        [_part("definition/expressions.tmdl", EXPRESSIONS_TMDL)]
    )
    assert expressions["actuals_query"].startswith("let")
    tables = parse_tmdl_to_admin_tables(
        [_part("definition/tables/Planning.tmdl", TABLE_TMDL)]
    )
    planning = tables["Planning"]
    assert planning["mquery_expression"] == (
        'let\n    Source = Table.Combine({actuals_query, #"budget query"})\nin\n    Source'
    )
    measures = {m["name"]: m["expression"] for m in planning["measures"]}
    assert measures == {
        "Plan Total": "VAR s = SUM(Planning[amount])\nRETURN s",
        "Rows": "COUNTROWS(Planning)",
    }
