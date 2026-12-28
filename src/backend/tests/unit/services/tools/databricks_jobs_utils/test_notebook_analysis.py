"""parameter_guidance: parameter advice from a notebook's path."""

from src.services.tools.databricks_jobs_utils.notebook_analysis import (
    parameter_guidance,
)


def test_a_search_notebook_gets_pagination_parameters():
    result = parameter_guidance("/path/to/gmaps_search_notebook.py")
    assert "search/pagination job" in result
    for name in ("search_id", "latitude", "longitude"):
        assert name in result


def test_a_google_maps_notebook_gets_map_parameters():
    result = parameter_guidance("/path/to/google_maps_pagination.py")
    assert "search/pagination job" in result
    for name in ("zoom", "language", "country"):
        assert name in result


def test_an_etl_notebook_gets_path_and_batch_parameters():
    result = parameter_guidance("/path/to/etl_transform_notebook.py")
    assert "ETL job" in result
    for name in ("source_path", "target_path", "batch_size"):
        assert name in result


def test_an_extract_notebook_gets_a_date_range():
    result = parameter_guidance("/path/to/data_extract_job.py")
    assert "ETL job" in result
    assert "date_range" in result


def test_any_other_notebook_gets_the_general_guidelines():
    result = parameter_guidance("/path/to/generic_notebook.py")
    assert "General parameter guidelines" in result
    assert "dbutils.widgets.get()" in result
