"""Source-layer columns with names Delta refuses (``Plant Name``, ``KBI (Value)``, ``sum(x)``).

A materialized view's column names may not contain space, comma, semicolon, braces, parentheses,
newline, tab or ``=``, even back-quoted. Power Query keeps such names, and the metric views
reference them. One rule names the physical column, and the DDL, the probe and the YAML all read
that one map: these tests pin the rule and check that the DDL and the references agree.
"""

import base64
import json
import re
import zlib
from types import SimpleNamespace

import pytest

from src.services.tools.metric_view_utils.embedded_tables import embedded_column_names
from src.services.tools.metric_view_utils.source_artifacts import build_source_layer
from src.services.tools.metric_view_utils.source_columns import (
    column_renames,
    columns_read,
    name_unnamed_select_items,
    physical_column_map,
    physical_column_name,
    rename_references,
    view_column_renames,
)
from src.services.tools.metric_view_utils.source_layer_emitter import (
    TableSource,
    ViewSpec,
    emit_view,
)

# Every character the warehouse refuses, plus the other separators a name can carry.
INVALID_CHARS = [
    " ",
    ",",
    ";",
    "{",
    "}",
    "(",
    ")",
    "\n",
    "\t",
    "=",
    "%",
    ".",
    "-",
    "/",
    "&",
]
PHYSICAL = re.compile(r"[a-z0-9_]+")


def _deflate(rows):
    raw = zlib.compressobj(9, zlib.DEFLATED, -15)
    return base64.b64encode(
        raw.compress(json.dumps(rows).encode()) + raw.flush()
    ).decode()


# An "enter data" table whose PBI column names carry spaces and parentheses.
EMBEDDED_ROWS = [["Engaged Talent", "7"], ["Safety", "3"]]
EMBEDDED_M = (
    'let\n    Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("'
    + _deflate(EMBEDDED_ROWS)
    + '", BinaryEncoding.Base64), Compression.Deflate)), let _t = ((type nullable text) meta '
    '[Serialized.Text = true]) in type table [#"Plant Name" = _t, #"KBI (Value)" = _t]),\n'
    '    #"Changed Type" = Table.TransformColumnTypes(Source,{{"Plant Name", type text}})\n'
    'in\n    #"Changed Type"'
)


@pytest.mark.parametrize("char", INVALID_CHARS)
def test_each_invalid_character_gives_a_physical_name(char):
    name = f"Plant{char}Name"
    physical = physical_column_name(name)
    assert PHYSICAL.fullmatch(physical), physical
    # ``%`` keeps the meaning ``to_snake_case`` gives it everywhere else (``%age`` -> ``_pct``).
    assert physical == ("plant_pctname" if char == "%" else "plant_name")


def test_a_name_with_nothing_left_gets_a_fallback():
    assert physical_column_name("()") == "column"


def test_a_physical_name_is_never_renamed():
    assert physical_column_map(["Plant_Name", "order_id", "Amount2"]) == {}


def test_names_are_physical_after_renaming_with_no_collisions():
    mapping = physical_column_map(
        ["Plant Name", "KBI (Value)", "sum(gross_profit_total)"]
    )
    assert mapping == {
        "KBI (Value)": "kbi_value",
        "Plant Name": "plant_name",
        "sum(gross_profit_total)": "sum_gross_profit_total",
    }


def test_a_collision_with_a_physical_name_takes_the_next_free_suffix():
    # ``plant_name`` is a physical name already in the view and keeps its place.
    mapping = physical_column_map(["plant_name", "Plant Name", "Plant-Name"])
    assert mapping == {"Plant Name": "plant_name_2", "Plant-Name": "plant_name_3"}


def test_collision_suffixes_do_not_depend_on_column_order():
    forward = physical_column_map(["Plant Name", "Plant-Name", "plant_name"])
    backward = physical_column_map(["plant_name", "Plant-Name", "Plant Name"])
    assert forward == backward


def test_names_differing_only_in_case_do_not_collide():
    mapping = physical_column_map(["Plant Name", "PLANT NAME"])
    assert len(set(mapping.values())) == 2
    assert all(PHYSICAL.fullmatch(v) for v in mapping.values())


def test_column_renames_keep_the_fact_alias_rule_and_add_the_physical_names():
    renames = column_renames({"fact": ["id", "source", "Plant Name", "KBI (Value)"]})
    assert renames == {
        "fact": {
            "source": "source_",
            "plant name": "plant_name",
            "kbi (value)": "kbi_value",
        }
    }


def test_column_renames_is_empty_for_physical_columns():
    assert column_renames({"dim": ["id", "plant_name"]}) == {}


def test_references_are_rewritten_and_keep_their_quoting():
    renames = {"plant name": "plant_name", "kbi (value)": "kbi_value"}
    text = "SUM(source.`KBI (Value)`) + COUNT(source.`Plant Name`) + source.id"
    assert rename_references(text, "source", renames) == (
        "SUM(source.`kbi_value`) + COUNT(source.`plant_name`) + source.id"
    )


def test_a_bare_reference_to_a_renamed_column_stays_bare():
    assert (
        rename_references("source.source", "source", {"source": "source_"})
        == "source.source_"
    )


def test_columns_read_sees_back_quoted_names_with_spaces():
    text = "SUM(source.`KBI (Value)`) + source.amount"
    assert columns_read(text, "source") == {"kbi (value)", "amount"}


def test_an_unaliased_call_on_its_own_line_gets_a_physical_name():
    sql = "SELECT\n  plant,\n  sum(co012.gross_profit_total),\n  SUM(amount) AS amount\nFROM t"
    assert name_unnamed_select_items(sql) == (
        "SELECT\n  plant,\n  sum(co012.gross_profit_total) AS sum_co012_gross_profit_total,\n"
        "  SUM(amount) AS amount\nFROM t"
    )


def test_the_last_unaliased_call_before_from_gets_a_physical_name():
    sql = "SELECT\n  plant,\n  avg(margin)\nFROM t"
    assert (
        name_unnamed_select_items(sql)
        == "SELECT\n  plant,\n  avg(margin) AS avg_margin\nFROM t"
    )


def test_a_call_inside_an_expression_is_left_as_written():
    sql = "SELECT\n  CASE WHEN\n  coalesce(x)\n  END AS y\nFROM t"
    assert name_unnamed_select_items(sql) == sql


def test_an_aliased_call_is_left_as_written():
    sql = "SELECT\n  sum(x) AS total,\n  plant\nFROM t"
    assert name_unnamed_select_items(sql) == sql


def test_the_native_base_with_an_unaliased_call_is_emitted_with_a_name():
    native = "SELECT plant,\n  sum(co012.gross_profit_total),\n  amount\nFROM co012"
    emitted = emit_view(
        ViewSpec(
            table_name="Fact",
            target_view="`cat`.`sch`.`src_fact`",
            source=TableSource(native_sql=native),
            materialized=True,
        )
    )
    assert "sum(co012.gross_profit_total)" in emitted.ddl
    assert (
        "sum(co012.gross_profit_total) AS sum_co012_gross_profit_total," in emitted.ddl
    )


def test_renamed_embedded_columns_are_excepted_and_re_exposed_under_their_names():
    emitted = emit_view(
        ViewSpec(
            table_name="Plant",
            target_view="`cat`.`sch`.`src_plant`",
            source=TableSource(
                native_sql="SELECT `Plant Name`, `KBI (Value)` FROM VALUES ('a', 1) AS t(`Plant Name`, `KBI (Value)`)"
            ),
            materialized=True,
            renamed_columns={"plant name": "plant_name", "kbi (value)": "kbi_value"},
        )
    )
    assert (
        "SELECT * EXCEPT (`plant name`, `kbi (value)`), "
        "`plant name` AS plant_name, `kbi (value)` AS kbi_value"
    ) in emitted.ddl


def test_the_embedded_table_column_list_is_read_from_its_m():
    assert embedded_column_names(EMBEDDED_M) == ["Plant Name", "KBI (Value)"]
    assert embedded_column_names("let x = 1 in x") == []


def test_the_ddl_and_the_yaml_reference_agree_on_every_physical_name():
    """End to end for an embedded table: the view's DDL re-exposes each column under the name the
    metric view's expressions use."""
    renames = view_column_renames({}, {"Plant": EMBEDDED_M})
    assert renames == {
        "Plant": {"plant name": "plant_name", "kbi (value)": "kbi_value"}
    }

    result = build_source_layer(
        {},
        {"Plant": SimpleNamespace(native_query_sql="", source_table="")},
        {"read_from_source_layer": True},
        "cat",
        "sch",
        mquery_expressions={"Plant": EMBEDDED_M},
        column_renames=renames,
    )
    ddl = result["Plant"]["ddl"]
    assert result["Plant"]["error"] is None
    # The DDL exposes the physical names...
    assert "`plant name` AS plant_name" in ddl
    assert "`kbi (value)` AS kbi_value" in ddl
    # ...and the metric view's reference to the PBI name is rewritten to the same physical name.
    assert (
        rename_references("SUM(source.`KBI (Value)`)", "source", renames["Plant"])
        == "SUM(source.`kbi_value`)"
    )
