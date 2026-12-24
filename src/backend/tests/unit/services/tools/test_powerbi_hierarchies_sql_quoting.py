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
    assert "('Odd\\'s', 'T', 0, 'col name', 'col name')" in out["metadata_insert_sql"]


def test_a_line_break_in_a_name_stays_inside_its_comment_line():
    out = PowerBIHierarchiesTool()._generate_dimension_sql(
        [_hierarchy(name="Geo\nDROP TABLE x;")], "main", "default"
    )
    lines = out["dimension_views"][0].splitlines()
    assert "-- Hierarchy: Geo DROP TABLE x;" in lines
    assert not any(line.startswith("DROP TABLE") for line in lines)


def _select_list(view: str) -> str:
    """The SELECT list as the warehouse reads it: ``--`` comments removed."""
    lines = (line.split("--")[0].strip() for line in view.splitlines())
    code = " ".join(line for line in lines if line)
    return code.split("SELECT DISTINCT", 1)[1].split(" FROM ", 1)[0].strip()


def test_every_level_stays_its_own_column_after_the_comments_go():
    # The comma used to follow the "-- Level n" comment, so it was commented out
    # and the columns ran together: "Country City CONCAT(...)" (invalid SQL).
    # The path also stopped one level short of the documented full path.
    out = PowerBIHierarchiesTool()._generate_dimension_sql(
        [_hierarchy(columns=("Country", "Region", "City"))], "main", "default"
    )
    assert _select_list(out["dimension_views"][0]) == (
        "Country, Region, City, "
        "CONCAT(CAST(Country AS STRING), ' > ', CAST(Region AS STRING), ' > ', "
        "CAST(City AS STRING)) AS hierarchy_path"
    )


def test_a_single_level_is_followed_by_its_path_column():
    out = PowerBIHierarchiesTool()._generate_dimension_sql(
        [_hierarchy(columns=("Country",))], "main", "default"
    )
    assert _select_list(out["dimension_views"][0]) == (
        "Country, CAST(Country AS STRING) AS hierarchy_path"
    )
