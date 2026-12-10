"""The Database resource key is whatever app.yaml binds, not a fixed name.

The Databricks Apps UI names a new Lakebase Database resource ``postgres``, and
``src/app.yaml`` binds ``KASAL_LAKEBASE_RESOURCE`` to that key. The deploy
preflight reads the key from app.yaml, so the two cannot drift apart.
"""

import os
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "src")
)

from deployment_resources import validate_resources

APP_YAML = Path(__file__).resolve().parents[4] / "src" / "app.yaml"

ENV = [
    {"name": "KASAL_SQL_WAREHOUSE_ID", "valueFrom": "sql-warehouse"},
    {"name": "KASAL_LAKEBASE_RESOURCE", "valueFrom": "postgres"},
]


def _resource(name, database=None, postgres=None):
    return SimpleNamespace(name=name, database=database, postgres=postgres)


def _validate(tmp_path, env, resources):
    app_yaml = tmp_path / "app.yaml"
    app_yaml.write_text(yaml.safe_dump({"env": env}))
    client = MagicMock()
    client.apps.get.return_value = SimpleNamespace(resources=resources)
    return validate_resources(client, "kasal", app_yaml)


def test_the_database_bound_under_the_app_yaml_key_is_accepted(tmp_path):
    resources = [_resource("sql-warehouse"), _resource("postgres", postgres=object())]

    bound = _validate(tmp_path, ENV, resources)

    assert bound == {"KASAL_SQL_WAREHOUSE_ID", "KASAL_LAKEBASE_RESOURCE"}


def test_the_database_stays_optional_under_the_app_yaml_key(tmp_path):
    assert _validate(tmp_path, ENV, [_resource("sql-warehouse")]) == {
        "KASAL_SQL_WAREHOUSE_ID"
    }


def test_a_database_under_another_key_is_rejected_naming_the_expected_one(tmp_path):
    resources = [_resource("sql-warehouse"), _resource("lakebase", postgres=object())]

    with pytest.raises(ValueError, match="named 'postgres'"):
        _validate(tmp_path, ENV, resources)


def test_the_shipped_app_yaml_binds_the_database_to_the_ui_default_key():
    env = yaml.safe_load(APP_YAML.read_text())["env"]
    binding = {row["name"]: row.get("valueFrom") for row in env}

    assert binding["KASAL_LAKEBASE_RESOURCE"] == "postgres"
