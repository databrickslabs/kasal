"""Regression tests for the field-parameter SQL export (sql_script / kpi_views / sql_text)."""

from src.services.tools.powerbi_field_parameters_utils.sql_script import (
    build_sql_script,
)
from src.services.tools.powerbi_sql_text import (
    comment_text,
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
    assert sql_literal("it's\x00") == "'it''s'"
