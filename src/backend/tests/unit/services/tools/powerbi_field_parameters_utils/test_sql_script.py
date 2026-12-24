"""Regression tests for the field-parameter SQL export (sql_script / kpi_views / sql_text)."""

from src.services.tools.powerbi_field_parameters_utils.sql_script import (
    build_sql_script,
)
from src.services.tools.powerbi_sql_text import (
    comment_text,
    one_line_literal,
    sql_literal,
)


def _translate(expr, table):
    return "SUM(x)" if expr else "NULL"


def _pattern(name):
    return "{measure}"


FP = [
    {
        "name": "Sel",
        "items": [
            {
                "label": "Revenue",
                "source_table": "Sales",
                "source_measure": "Rev",
                "ordinal": 0,
            }
        ],
    }
]
RM = [{"name": "Rev", "table": "Sales", "expression": "SUM(Sales[A])"}]


def _script(catalog="main", schema="default"):
    return build_sql_script(FP, [], RM, catalog, schema, _translate, _pattern)


def test_plain_names_are_written_bare():
    out = _script()
    assert "CREATE OR REPLACE VIEW main.default.v_kpi_base AS" in out
    assert "FROM main.default.Sales" in out


def test_unusual_names_are_quoted_not_spliced_raw():
    out = _script("main-x", "sch name")
    assert "CREATE OR REPLACE VIEW `main-x`.`sch name`.v_kpi_base AS" in out
    assert "main-x.sch name" not in out


def test_a_line_break_in_a_name_cannot_end_a_comment_early():
    out = _script("cat\nDROP TABLE x;", "default")
    usage = "-- SELECT * FROM `cat DROP TABLE x;`.default.v_kpi_base;"
    assert usage in out.splitlines()
    assert not any(line.startswith("DROP TABLE") for line in out.splitlines())


def test_comment_text_blanks_every_line_break():
    assert comment_text("a\nb\rc\u2028d") == "a b c d"


def test_sql_literal_escapes_quotes_and_nul():
    assert sql_literal("it's\x00") == "'it\\'s'"


def _real_script(expression):
    """The script built with the tool's own DAX translation, not the stub above."""
    from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
        PowerBIFieldParametersCalculationGroupsTool,
    )

    translate = (
        PowerBIFieldParametersCalculationGroupsTool()._translate_dax_to_sql_simple
    )
    measures = [{"name": "Rev", "table": "Sales", "expression": expression}]
    return build_sql_script(FP, [], measures, "main", "default", translate, _pattern)


def test_a_quote_in_a_measure_reaches_the_view_as_written():
    # The translation used to double every quote itself, so the view's expression
    # became SUM(''Sales Data''[Amount]) and the measure table escaped it twice.
    out = _real_script("SUM('Sales Data'[Amount])")
    assert "SUM('Sales Data'[Amount]) AS kpi_value" in out
    assert "''Sales Data''[Amount]) AS kpi_value" not in out


def test_a_quote_in_a_measure_is_escaped_once_in_the_measure_table():
    out = _real_script("SUM('Sales Data'[Amount])")
    row = next(line for line in out.splitlines() if line.startswith("('Rev'"))
    assert row.count(sql_literal("SUM('Sales Data'[Amount])")) == 2


def test_a_measure_with_no_expression_stores_null_not_the_text_null():
    from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
        PowerBIFieldParametersCalculationGroupsTool,
    )

    translate = (
        PowerBIFieldParametersCalculationGroupsTool()._translate_dax_to_sql_simple
    )
    measures = [{"name": "Rev", "table": "Sales", "expression": None}]
    out = build_sql_script(FP, [], measures, "main", "default", translate, _pattern)
    row = next(line for line in out.splitlines() if line.startswith("('Rev'"))
    assert row.endswith(", NULL);") and "'NULL'" not in row


def test_one_line_literal_writes_a_line_break_as_an_escape_after_escaping():
    # A real line break becomes \n; a typed backslash-n stays two characters.
    assert one_line_literal("a\nb\\n") == "'a\\nb\\\\n'"


def test_a_calculation_item_keeps_its_line_breaks_on_one_row():
    groups = [
        {
            "name": "Time",
            "precedence": 1,
            "items": [{"name": "YTD", "ordinal": 0, "expression": "a\n'b'\\"}],
        }
    ]
    script = build_sql_script([], groups, [], "main", "default", _translate, _pattern)
    assert "('Time', 'YTD', 'a\\n\\'b\\'\\\\', " in script
