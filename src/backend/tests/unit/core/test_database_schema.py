"""Which PostgreSQL schema holds an installation's tables.

Every Databricks App connects as its own service principal, and PostgreSQL lets
only an object's OWNER alter it. When two installations shared the ``kasal``
schema, the second one could not add a column to (or index) a table the first
one created, so its startup failed with ``must be owner of table``. Each
installation therefore gets a schema of its own, named after the identity that
creates and owns it, so that conflict cannot arise.
"""

import hashlib

import pytest

from src.core import databricks_app as app

_APP = {
    "DATABRICKS_APP_NAME": "kasal",
    "DATABRICKS_APP_PORT": "8000",
    "DATABRICKS_WORKSPACE_ID": "123",
    "DATABRICKS_HOST": "https://example.com",
    "DATABRICKS_CLIENT_ID": "11111111-2222-3333-4444-555555555555",
}


def _expected(workspace_id: str, client_id: str) -> str:
    digest = hashlib.sha256(f"{workspace_id}:{client_id}".encode()).hexdigest()
    return f"kasal_{digest[:16]}"


@pytest.fixture(autouse=True)
def _no_pinned_schema(monkeypatch):
    """A schema pinned by another test (or the shell) must not leak in, and one
    pinned here must not leak out: setenv first so teardown restores "unset"."""
    for name in ("KASAL_DB_SCHEMA", "KASAL_DB_PGVECTOR_SCHEMA"):
        monkeypatch.setenv(name, "unused")
        monkeypatch.delenv(name)


def test_outside_databricks_apps_it_is_the_kasal_schema():
    assert app.database_schema({}) == "kasal"
    assert app.LEGACY_DATABASE_SCHEMA == "kasal"


def test_each_installation_gets_a_schema_named_after_its_identity():
    assert app.database_schema(_APP) == _expected("123", _APP["DATABRICKS_CLIENT_ID"])


def test_the_name_is_stable_for_one_installation_and_differs_between_them():
    other_app = {**_APP, "DATABRICKS_CLIENT_ID": "99999999-0000-0000-0000-000000000000"}
    other_workspace = {**_APP, "DATABRICKS_WORKSPACE_ID": "456"}

    assert app.database_schema(_APP) == app.database_schema(dict(_APP))
    assert (
        len({app.database_schema(e) for e in (_APP, other_app, other_workspace)}) == 3
    )


def test_the_name_is_a_plain_postgres_identifier():
    name = app.database_schema(_APP)

    assert len(name) <= 63
    assert name == name.lower() and name.replace("_", "").isalnum()


def test_without_an_app_identity_it_falls_back_to_the_kasal_schema():
    assert app.database_schema({**_APP, "DATABRICKS_CLIENT_ID": ""}) == "kasal"


@pytest.mark.parametrize("env", [{}, _APP])
def test_kasal_db_schema_overrides_the_default(env):
    assert app.database_schema({**env, "KASAL_DB_SCHEMA": "team_kasal"}) == "team_kasal"


@pytest.mark.parametrize(
    "bad",
    ["Kasal", "kasal-n", '"kasal"', "kasal; drop", "1kasal", "pg_kasal", "a" * 64],
)
def test_a_schema_name_that_is_not_a_plain_identifier_is_refused(bad):
    with pytest.raises(ValueError, match="KASAL_DB_SCHEMA"):
        app.database_schema({"KASAL_DB_SCHEMA": bad})


def test_pinning_a_schema_makes_every_later_lookup_and_child_process_agree(
    monkeypatch,
):
    for key, value in _APP.items():
        monkeypatch.setenv(key, value)

    app.pin_database_schema("kasal")

    assert app.database_schema() == "kasal"
    assert app.child_environment()["KASAL_DB_SCHEMA"] == "kasal"


def test_pinning_refuses_a_name_that_is_not_a_plain_identifier():
    with pytest.raises(ValueError, match="KASAL_DB_SCHEMA"):
        app.pin_database_schema("bad name")


def test_pgvector_is_expected_in_public_unless_startup_found_it_elsewhere():
    assert app.pgvector_schema({}) == "public"
    assert app.pgvector_schema({"KASAL_DB_PGVECTOR_SCHEMA": "kasal"}) == "kasal"


def test_pinning_the_pgvector_schema_reaches_child_processes(monkeypatch):
    for key, value in _APP.items():
        monkeypatch.setenv(key, value)

    app.pin_pgvector_schema("kasal")

    assert app.pgvector_schema() == "kasal"
    assert app.child_environment()["KASAL_DB_PGVECTOR_SCHEMA"] == "kasal"


def test_a_pgvector_schema_that_is_not_a_plain_identifier_is_refused():
    with pytest.raises(ValueError, match="KASAL_DB_PGVECTOR_SCHEMA"):
        app.pgvector_schema({"KASAL_DB_PGVECTOR_SCHEMA": "Kasal; drop"})
