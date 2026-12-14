"""Configured dimension columns of a joined table, against the real columns of its source view.

A configured name is not always the view's own spelling (a period table's ``PeriodName`` is configured
as ``period_name``; a loader's ``_loader_note`` as ``loader_note``), and a configured column
can be missing from the view altogether. Made-up table and column names.
"""

from src.services.tools.metric_view_utils.join_detector import (
    JoinDetector,
    _real_column,
)

CONFIG = {
    "join_key_map": {
        "Dim_Period": {
            "alias": "dim_period",
            "join_key": "date_key",
            "dim_key": "date_id",
            "dim_columns": ["period_name", "period_key", "loader_note", "absent_col"],
        }
    }
}
JOINS = [
    {
        "name": "dim_period",
        "source": "cat.sch.src_dim_period",
        "join_on": "source.date_key = dim_period.date_id",
    }
]


def _dims(source_columns):
    detector = JoinDetector({}, CONFIG, source_columns=source_columns)
    return [(d["name"], d["expr"]) for d in detector.get_dim_dimensions(JOINS, None)]


def test_without_known_source_columns_the_configured_names_are_used_as_they_are():
    assert _dims(None) == [
        ("period_name", "dim_period.period_name"),
        ("period_key", "dim_period.period_key"),
        ("loader_note", "dim_period.loader_note"),
        ("absent_col", "dim_period.absent_col"),
    ]


def test_each_configured_column_reads_the_real_column_and_a_missing_one_is_left_out():
    real = {"Dim_Period": ["period_key", "PeriodName", "_loader_note"]}

    assert _dims(real) == [
        ("period_name", "dim_period.PeriodName"),
        ("period_key", "dim_period.period_key"),
        ("loader_note", "dim_period._loader_note"),
    ]


def test_an_empty_column_list_for_the_table_changes_nothing():
    # An empty list means the view could not be read: the names are not judged by it.
    assert len(_dims({"Dim_Period": []})) == 4


def test_the_columns_of_another_table_change_nothing():
    assert len(_dims({"Other_Table": ["period_key"]})) == 4


def test_a_real_column_matches_exactly_before_it_matches_loosely():
    assert _real_column("period_name", ["PeriodName", "Period_Name"]) == "Period_Name"


def test_an_ambiguous_loose_match_is_no_match():
    assert _real_column("period_name", ["PeriodName", "Period_Name_"]) is None
