"""A disconnected total's column is the model's own name, quoted for Databricks SQL."""

from src.services.tools.metric_view_utils.disconnected_totals import Total, _total_sql


def test_a_plain_column_is_backtick_quoted():
    total = Total(table="t", column="amount", function="SUM", name="m")
    assert "t.`amount`" in _total_sql(total, "t")


def test_a_backtick_in_the_column_name_is_doubled():
    total = Total(table="t", column="a` FROM secret --", function="SUM", name="m")
    sql = _total_sql(total, "t")
    assert "t.`a`` FROM secret --`" in sql
