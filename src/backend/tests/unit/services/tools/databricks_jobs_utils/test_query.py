"""Query parameters reach the Jobs API in the spelling it reads."""

from src.services.tools.databricks_jobs_utils import encode_query


def test_booleans_are_lowercase():
    assert encode_query({"expand_tasks": True, "active_only": False}) == (
        "expand_tasks=true&active_only=false"
    )


def test_none_is_dropped_and_other_values_are_kept():
    assert encode_query({"limit": 25, "page_token": None, "name": "a b"}) == (
        "limit=25&name=a+b"
    )
