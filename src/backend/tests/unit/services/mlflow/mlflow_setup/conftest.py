"""Fixtures for the mlflow_setup suites."""

import pytest


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    """Clean up SPN environment variables between tests."""
    for key in [
        "DATABRICKS_HOST",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "DATABRICKS_TOKEN",
    ]:
        monkeypatch.delenv(key, raising=False)
    yield
