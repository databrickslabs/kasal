"""Regression tests for the ``zip(..., strict=True)`` in the Lakebase row path.

The column list and the row tuples come from the same SELECT, so a width
mismatch means the mapping is wrong; it must raise instead of writing values
into the wrong columns.
"""

import pytest

from src.services.databricks.lakebase.migration import LakebaseMigrationService


def test_matching_row_maps_each_value_to_its_column():
    service = LakebaseMigrationService()

    rows = service._normalize_rows_for_insert("some_table", [(1, "x")], ["a", "b"])

    assert rows == [{"a": 1, "b": "x"}]


def test_row_narrower_than_the_column_list_raises():
    service = LakebaseMigrationService()

    with pytest.raises(ValueError):
        service._normalize_rows_for_insert("some_table", [(1,)], ["a", "b"])


def test_row_wider_than_the_column_list_raises():
    service = LakebaseMigrationService()

    with pytest.raises(ValueError):
        service._normalize_rows_for_insert("some_table", [(1, 2, 3)], ["a", "b"])
