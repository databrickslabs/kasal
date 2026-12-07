"""Power BI report filters as SQL predicates on metric view dimensions."""

import pytest

from src.services.tools.dashboard_creator_utils.pbi_filters import (
    Column,
    UnsupportedFilter,
    literal_sql,
    parse_filter,
)

from .report_fixture import aliased, comparison_filter, in_filter, lit

DIMS = {"Region": "region", "Year": "order_year", "Day": "order_date"}


def _sql(filter_object):
    return parse_filter(filter_object).render(lambda column: DIMS.get(column.name))


def _where(condition):
    return {
        "From": [{"Name": "t", "Entity": "Store"}],
        "Where": [{"Condition": condition}],
    }


@pytest.mark.parametrize(
    "value, sql",
    [
        ("'West'", "'West'"),
        ("'O''Neil'", "'O\\'Neil'"),
        ("'a\\b'", "'a\\\\b'"),
        ("12L", "12"),
        ("1.5D", "1.5"),
        ("-3", "-3"),
        ("true", "TRUE"),
        ("null", "NULL"),
        ("datetime'2024-03-01T00:00:00'", "TIMESTAMP'2024-03-01 00:00:00'"),
        ("datetime'2024-03-01'", "TIMESTAMP'2024-03-01 00:00:00'"),
    ],
)
def test_literals(value, sql):
    assert literal_sql(value) == sql


@pytest.mark.parametrize(
    "value", ["West", "1; DROP TABLE x", "datetime'now'", "", None]
)
def test_anything_else_is_not_a_literal(value):
    with pytest.raises(UnsupportedFilter):
        literal_sql(value)


def test_a_selection_is_an_in_list_on_the_dimension():
    predicate = parse_filter(in_filter("Store", "Region", "'West'", "'North'"))
    assert predicate.columns == [Column("Store", "Region")]
    assert predicate.describe() == "Store[Region] IN ('West', 'North')"
    assert (
        predicate.render(lambda c: DIMS.get(c.name)) == "`region` IN ('West', 'North')"
    )


def test_a_column_without_a_dimension_renders_nothing():
    assert (
        parse_filter(in_filter("Store", "Manager", "'Kim'")).render(lambda c: None)
        is None
    )


def test_blank_in_a_selection_is_is_null():
    assert (
        _sql(in_filter("Store", "Region", "'West'", "null"))
        == "(`region` IN ('West') OR `region` IS NULL)"
    )
    assert _sql(in_filter("Store", "Region", "null")) == "`region` IS NULL"


def test_an_exclusion_keeps_blank_rows_as_power_bi_does():
    selection = in_filter("Store", "Region", "'West'")["Where"][0]["Condition"]
    assert (
        _sql(_where({"Not": {"Expression": selection}}))
        == "(`region` NOT IN ('West') OR `region` IS NULL)"
    )
    equal = {
        "Comparison": {
            "ComparisonKind": 0,
            "Left": aliased("t", "Region"),
            "Right": lit("'West'"),
        }
    }
    assert (
        _sql(_where({"Not": {"Expression": equal}}))
        == "(`region` <> 'West' OR `region` IS NULL)"
    )


def test_comparisons_ranges_and_boolean_combinations():
    assert (
        _sql(comparison_filter("Calendar", "Year", 2, "2024L"))
        == "`order_year` >= 2024"
    )
    low = {
        "Comparison": {
            "ComparisonKind": 1,
            "Left": aliased("t", "Year"),
            "Right": lit("2020L"),
        }
    }
    high = {
        "Comparison": {
            "ComparisonKind": 4,
            "Left": aliased("t", "Year"),
            "Right": lit("2024L"),
        }
    }
    assert (
        _sql(_where({"And": {"Left": low, "Right": high}}))
        == "(`order_year` > 2020 AND `order_year` <= 2024)"
    )
    assert (
        _sql(_where({"Or": {"Left": low, "Right": high}}))
        == "(`order_year` > 2020 OR `order_year` <= 2024)"
    )
    between = {
        "Between": {
            "Expression": aliased("t", "Day"),
            "LowerBound": lit("datetime'2024-01-01T00:00:00'"),
            "UpperBound": lit("datetime'2024-12-31T00:00:00'"),
        }
    }
    assert _sql(_where(between)) == (
        "`order_date` BETWEEN TIMESTAMP'2024-01-01 00:00:00' AND TIMESTAMP'2024-12-31 00:00:00'"
    )


def test_several_where_items_are_anded():
    both = in_filter("Store", "Region", "'West'")
    both["Where"].append(comparison_filter("Store", "Year", 3, "2024L")["Where"][0])
    assert _sql(both) == "`region` IN ('West') AND `order_year` < 2024"


def test_a_dimension_name_cannot_leave_its_quotes():
    predicate = parse_filter(in_filter("Store", "Region", "'West'"))
    assert predicate.render(lambda c: "a` OR 1=1 --") == "`a`` OR 1=1 --` IN ('West')"


def test_a_filter_without_conditions_restricts_nothing():
    assert (
        parse_filter({"From": [], "Where": []}) is None and parse_filter(None) is None
    )


@pytest.mark.parametrize(
    "condition, reason",
    [
        (
            {"Contains": {"Left": aliased("t", "Region"), "Right": lit("'We'")}},
            "Contains condition",
        ),
        (
            {
                "In": {
                    "Expressions": [aliased("t", "Region"), aliased("t", "Year")],
                    "Values": [[lit("'W'"), lit("1L")]],
                }
            },
            "selection over several columns",
        ),
        (
            {
                "Comparison": {
                    "ComparisonKind": 2,
                    "Left": aliased("t", "Day"),
                    "Right": {"DateSpan": {}},
                }
            },
            "compares with a DateSpan value, not a literal",
        ),
        (
            {
                "Comparison": {
                    "ComparisonKind": 1,
                    "Left": {"Measure": {"Property": "Revenue"}},
                    "Right": lit("1L"),
                }
            },
            "filters on a Measure, not a column",
        ),
        (
            {
                "Comparison": {
                    "ComparisonKind": 9,
                    "Left": aliased("t", "Year"),
                    "Right": lit("1L"),
                }
            },
            "comparison kind 9",
        ),
    ],
)
def test_what_cannot_be_translated_says_why(condition, reason):
    with pytest.raises(UnsupportedFilter, match=reason):
        parse_filter(_where(condition))


def test_a_subquery_source_is_refused():
    with pytest.raises(UnsupportedFilter, match="subquery"):
        parse_filter(
            {"From": [{"Name": "q", "Expression": {"Subquery": {}}}], "Where": [{}]}
        )


# ── a choice of text values is also kept as a selection (a filter widget's default) ──


def test_a_choice_of_text_values_is_kept_as_a_selection():
    chosen = parse_filter(in_filter("Store", "Region", "'West'", "'It''s'")).selection
    assert chosen.column == Column("Store", "Region")
    assert chosen.values == ("West", "It's")
    equal = parse_filter(comparison_filter("Store", "Region", 0, "'West'")).selection
    assert equal.values == ("West",)


@pytest.mark.parametrize(
    "filter_object",
    [
        in_filter("Calendar", "Year", "2024L", "2025L"),  # numbers
        in_filter("Store", "Region", "'West'", "null"),  # a blank among the values
        comparison_filter("Calendar", "Year", 2, "2024L"),  # a range
        comparison_filter("Calendar", "Year", 0, "2024L"),  # a number
        {
            "From": [{"Name": "t", "Entity": "Store"}],
            "Where": [
                {
                    "Condition": {
                        "Not": {
                            "Expression": in_filter("Store", "Region", "'West'")[
                                "Where"
                            ][0]["Condition"]
                        }
                    }
                }
            ],
        },
        {  # two conditions in one filter
            "From": [{"Name": "t", "Entity": "Store"}],
            "Where": in_filter("Store", "Region", "'West'")["Where"] * 2,
        },
    ],
)
def test_what_a_filter_widget_cannot_hold_has_no_selection(filter_object):
    predicate = parse_filter(filter_object)
    assert predicate is not None and predicate.selection is None
