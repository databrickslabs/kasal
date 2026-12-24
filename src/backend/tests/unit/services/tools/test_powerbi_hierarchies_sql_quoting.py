"""Generated hierarchy SQL: names from the semantic model are quoted, never spliced raw."""

from src.services.tools.powerbi_hierarchies_tool import PowerBIHierarchiesTool


def _hierarchy(name="Geo", table="Sales Data", columns=("Country", "City")):
    return {
        "name": name,
        "table": table,
        "is_hidden": False,
        "description": None,
        "levels": [
            {"name": col, "ordinal": i, "column": col, "description": None}
            for i, col in enumerate(columns)
        ],
        "columns_ordered": list(columns),
    }


def test_plain_names_keep_the_bare_output():
    out = PowerBIHierarchiesTool()._generate_dimension_sql(
        [_hierarchy()], "main", "default"
    )
    view = out["dimension_views"][0]
    assert "CREATE OR REPLACE VIEW main.default.dim_Sales_Data_geo AS" in view
    assert "FROM main.default.Sales_Data" in view
    assert "ORDER BY Country, City;" in view


def test_an_apostrophe_in_a_name_cannot_break_out_of_a_literal():
    out = PowerBIHierarchiesTool()._generate_dimension_sql(
        [_hierarchy(name="Odd's", table="T", columns=("col name",))],
        "main",
        "default",
    )
    assert "`dim_T_odd's`" in out["dimension_views"][0]
    assert "`col name`" in out["dimension_views"][0]
    assert "('Odd''s', 'T', 0, 'col name', 'col name')" in out["metadata_insert_sql"]


def test_a_line_break_in_a_name_stays_inside_its_comment_line():
    out = PowerBIHierarchiesTool()._generate_dimension_sql(
        [_hierarchy(name="Geo\nDROP TABLE x;")], "main", "default"
    )
    lines = out["dimension_views"][0].splitlines()
    assert "-- Hierarchy: Geo DROP TABLE x;" in lines
    assert not any(line.startswith("DROP TABLE") for line in lines)
