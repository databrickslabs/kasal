"""Regression: derive_column_overrides picks the same admin column on every run.

Two admin columns that differ only by case (``ZZCode`` and ``ZzCode``) both match
the DAX reference ``zzcode``. The old code took the first one from a set, so the
result depended on PYTHONHASHSEED.
"""

from src.services.powerbi.column_rules import derive_column_overrides


def test_case_only_candidates_resolve_to_the_sorted_first_column():
    admin_tables = {"Sales": {"columns": [{"name": "ZZCode"}, {"name": "ZzCode"}]}}
    measures = [{"expression": "SUM(Sales[zzcode])"}]

    for _ in range(20):
        overrides = derive_column_overrides(measures, admin_tables)
        assert overrides == {"Sales.zzcode": "ZZCode"}
