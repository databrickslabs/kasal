"""PostgreSQL -> SQLite value conversion used by the backup path."""

from datetime import datetime

from src.utils.sqlite_backup_values import sqlite_row_values, sqlite_value


def test_booleans_become_integers():
    assert sqlite_value(True) == 1
    assert sqlite_value(False) == 0


def test_none_stays_none_and_dates_become_iso_text():
    assert sqlite_value(None) is None
    assert sqlite_value(datetime(2024, 1, 2, 3, 4, 5)) == "2024-01-02T03:04:05"


def test_dicts_and_lists_become_json_text():
    assert sqlite_value({"n": 5}) == '{"n": 5}'
    assert sqlite_value([1, "a"]) == '[1, "a"]'


def test_everything_else_becomes_a_string():
    assert sqlite_value(7) == "7"


def test_row_values_convert_each_column_in_order():
    assert sqlite_row_values((1, True, None, {"k": 1})) == ["1", 1, None, '{"k": 1}']
