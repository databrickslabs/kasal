"""A developer's local backend on a shared Lakebase schema acts as the owner role.

Inside Databricks Apps every connection already ran ``SET ROLE`` to the shared
owner role. A local backend (a developer's login, not an app's service
principal) did not, so the tables it created or altered were owned by the
developer's own role. The rules these tests pin:

- every Lakebase connection runs ``SET ROLE`` to ``KASAL_DB_ROLE`` (app or not);
- a login that may not SET ROLE is told the GRANT that fixes it;
- the ``REASSIGN OWNED`` that moves a login's objects is app-only and refused
  for a developer's login.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.db import lakebase_session
from src.db.installation_schema import InstallationSchemaError, act_as, hand_over_to
from src.utils.databricks_app import LakebaseAppResource

_APP_VARIABLES = (
    "DATABRICKS_APP_NAME",
    "DATABRICKS_APP_PORT",
    "DATABRICKS_WORKSPACE_ID",
    "PGHOST",
    "PGDATABASE",
    "PGUSER",
    "KASAL_DB_SCHEMA",
    "KASAL_DB_PGVECTOR_SCHEMA",
    "KASAL_DB_ROLE",
)


@pytest.fixture(autouse=True)
def _local_environment(monkeypatch):
    """A developer's machine: no app resource, no pinned schema or role."""
    for name in _APP_VARIABLES:
        monkeypatch.setenv(name, "unused")
        monkeypatch.delenv(name)
    assert LakebaseAppResource.from_env() is None
    return monkeypatch


class _FakeCursor:
    def __init__(self, dbapi: "_FakeDBAPI") -> None:
        self._dbapi = dbapi

    def execute(self, sql: str) -> None:
        if self._dbapi.error is not None:
            raise self._dbapi.error
        self._dbapi.statements.append(sql)

    def close(self) -> None:
        pass


class _FakeDBAPI:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.statements: list[str] = []
        self.committed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed = True


def _connect_listener(monkeypatch, login: str):
    """The ``connect`` listener :func:`act_as` registers, captured for a direct call."""
    captured = {}

    def listens_for(target, name):
        assert name == "connect"

        def register(fn):
            captured["listener"] = fn
            return fn

        return register

    monkeypatch.setattr("sqlalchemy.event.listens_for", listens_for)
    engine = SimpleNamespace(sync_engine=object(), url=SimpleNamespace(username=login))
    act_as(engine, "kasal_owner")
    return captured["listener"]


def test_every_connection_of_a_developer_login_sets_the_role(_local_environment):
    listener = _connect_listener(_local_environment, "dev_login")
    dbapi = _FakeDBAPI()

    listener(dbapi, None)

    assert dbapi.statements == ['SET ROLE "kasal_owner"']
    assert dbapi.committed


def test_a_login_that_may_not_set_the_role_is_told_the_grant(_local_environment):
    listener = _connect_listener(_local_environment, "dev_login")
    dbapi = _FakeDBAPI(error=Exception('permission denied to set role "kasal_owner"'))

    with pytest.raises(InstallationSchemaError) as err:
        listener(dbapi, None)

    message = str(err.value)
    assert 'GRANT kasal_owner TO "dev_login" WITH INHERIT TRUE, SET TRUE' in message
    assert "permission denied" in message
    assert not dbapi.committed


async def test_the_local_lakebase_engine_acts_as_the_pinned_role(_local_environment):
    _local_environment.setenv("KASAL_DB_ROLE", "kasal_owner")
    factory = lakebase_session.LakebaseSessionFactory("test-instance")
    with (
        patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u:p@h/d",
        ),
        patch(
            "src.db.lakebase_session.create_async_engine", return_value=MagicMock()
        ) as create,
        patch("src.db.lakebase_session.async_sessionmaker"),
        patch("src.db.lakebase_session.event"),
        patch("src.db.lakebase_session.asyncio.create_task"),
        patch("src.db.lakebase_session.act_as") as acting,
    ):
        await factory.create_engine()

    acting.assert_called_once_with(create.return_value, "kasal_owner")


async def test_without_a_pinned_role_a_local_engine_does_not_act_as(_local_environment):
    factory = lakebase_session.LakebaseSessionFactory("test-instance")
    with (
        patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u:p@h/d",
        ),
        patch("src.db.lakebase_session.create_async_engine", return_value=MagicMock()),
        patch("src.db.lakebase_session.async_sessionmaker"),
        patch("src.db.lakebase_session.event"),
        patch("src.db.lakebase_session.asyncio.create_task"),
        patch("src.db.lakebase_session.act_as") as acting,
    ):
        await factory.create_engine()

    acting.assert_not_called()


async def test_a_developer_login_never_reassigns_the_objects_it_owns(
    _local_environment,
):
    conn = AsyncMock()

    with pytest.raises(InstallationSchemaError) as err:
        await hand_over_to(conn, "kasal_owner")

    assert "developer" in str(err.value)
    conn.scalar.assert_not_awaited()
    conn.execute.assert_not_awaited()
