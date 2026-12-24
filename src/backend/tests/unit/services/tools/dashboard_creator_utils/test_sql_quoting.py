"""Generated dashboard dataset SQL quotes names and parameters; a plain name is unchanged."""

from src.services.tools.dashboard_creator_utils.build import _sql_for
from src.services.tools.dashboard_creator_utils.visual_matching import Match, match_sql


def test_plain_view_dims_and_measures_keep_the_bare_shape():
    sql = _sql_for("main.default.sales_mv", ["region"], ["revenue"])
    assert sql == (
        "SELECT `region`, MEASURE(`revenue`) AS `revenue` "
        "FROM `main`.`default`.`sales_mv` GROUP BY ALL"
    )


def test_a_view_part_with_a_space_is_quoted_and_a_predicate_is_kept():
    sql = _sql_for("main.my schema.sales", [], ["x"], where="`region` = 'a'")
    assert "FROM `main`.`my schema`.`sales`" in sql
    assert sql.endswith("WHERE `region` = 'a'")


def test_a_parameter_name_is_checked_and_its_value_is_an_integer():
    sql = _sql_for("main.default.mv", [], ["x"], params={"sel_1": 1})
    assert "FROM `main`.`default`.`mv`(sel_1 => 1)" in sql


def test_match_sql_quotes_each_name_part():
    m = Match(
        view="main.default.sales mv",
        dimensions=["region"],
        measures=["revenue"],
        parameters={"sel": 1},
    )
    sql = match_sql(m)
    assert sql == (
        "SELECT `region`, MEASURE(`revenue`) AS `revenue` "
        "FROM `main`.`default`.`sales mv`(sel => 1) GROUP BY ALL"
    )
