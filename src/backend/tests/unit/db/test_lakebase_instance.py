"""Which Lakebase instance the database layer connects to (``db/lakebase_instance``).

The resolution order is the one decision these tests pin: the configured name,
then the Databricks Apps binding, then a clear error, never an invented name.
"""

import pytest

from src.core.exceptions import LakebaseNotConfiguredError
from src.db import lakebase_instance as instance

_BIND = (
    "KASAL_LAKEBASE_RESOURCE",
    "PGHOST",
    "PGDATABASE",
    "PGUSER",
    "PGPORT",
)


@pytest.fixture
def env(monkeypatch):
    for key in (
        *_BIND,
        "DATABRICKS_APP_NAME",
        "DATABRICKS_APP_PORT",
        "DATABRICKS_WORKSPACE_ID",
        "DATABRICKS_HOST",
        "KASAL_DEPLOYMENT_MODE",
    ):
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


@pytest.fixture
def hosted(env):
    for key, value in {
        "DATABRICKS_APP_NAME": "kasal",
        "DATABRICKS_APP_PORT": "8000",
        "DATABRICKS_WORKSPACE_ID": "123",
        "DATABRICKS_HOST": "https://example.com",
    }.items():
        env.setenv(key, value)
    return env


class TestLakebaseInstance:
    def test_configured_name_wins(self, hosted):
        hosted.setenv("KASAL_LAKEBASE_RESOURCE", "bound")
        assert instance.resolve_lakebase_instance_name("configured") == "configured"

    def test_then_the_apps_binding(self, env):
        env.setenv("KASAL_LAKEBASE_RESOURCE", "bound")
        assert instance.resolve_lakebase_instance_name(None) == "bound"
        assert instance.lakebase_instance_from_config({"enabled": True}) == "bound"

    def test_then_the_bound_pg_host(self, hosted):
        for key, value in {"PGHOST": "pg", "PGDATABASE": "d", "PGUSER": "u"}.items():
            hosted.setenv(key, value)
        assert instance.resolve_lakebase_instance_name("") == "pg"

    def test_never_an_invented_default(self, env):
        with pytest.raises(LakebaseNotConfiguredError):
            instance.resolve_lakebase_instance_name(None)
        with pytest.raises(LakebaseNotConfiguredError):
            instance.lakebase_instance_from_config(None)
