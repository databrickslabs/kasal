"""Regression tests for LocalStorageBackend._as_dict_rows (zip strict=True).

Column names come from the cursor description of the same query that produced
the rows, so the mapping must keep returning one dict per row keyed by column.
"""

import sqlite3

from src.services.memory.storage.local import LocalStorageBackend


def test_as_dict_rows_keys_each_row_by_its_column_name():
    conn = sqlite3.connect(":memory:")
    try:
        cursor = conn.execute("SELECT 1 AS id, 'a' AS scope")

        rows = LocalStorageBackend._as_dict_rows(cursor)
    finally:
        conn.close()

    assert rows == [{"id": 1, "scope": "a"}]
