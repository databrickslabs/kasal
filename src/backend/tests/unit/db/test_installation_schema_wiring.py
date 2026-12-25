"""Every path to the database uses the installation's schema, not a fixed ``kasal``.

The schema an installation lives in is decided once at startup and pinned in
``KASAL_DB_SCHEMA`` (``utils/databricks_app.py``). Engines, the Lakebase setup
flow and the memory service all read it from there, so they cannot disagree.
"""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils import databricks_app
from src.utils.databricks_app import LakebaseAppResource, database_schema

_APP = {
    "DATABRICKS_APP_NAME": "kasal",
    "DATABRICKS_APP_PORT": "8000",
    "DATABRICKS_WORKSPACE_ID": "123",
    "DATABRICKS_HOST": "https://example.com",
    "DATABRICKS_CLIENT_ID": "11111111-2222-3333-4444-555555555555",
}


@pytest.fixture(autouse=True)
def _schema_env(monkeypatch):
    """setenv before delenv, so whatever a test pins is undone at teardown."""
    for name in ("KASAL_DB_SCHEMA", "KASAL_DB_PGVECTOR_SCHEMA", "KASAL_DB_ROLE"):
        monkeypatch.setenv(name, "unused")
        monkeypatch.delenv(name)
    return monkeypatch


# ---------------------------------------------------------------- engines


def test_the_search_path_is_the_installation_then_public_then_pgvector():
    from src.db.installation_schema import search_path_setting

    assert search_path_setting("kasal_a") == "kasal_a, public"
    assert search_path_setting("kasal_a", "public") == "kasal_a, public"
    assert search_path_setting("kasal_a", "kasal_a") == "kasal_a, public"
    # Last, so a table there can never stand in for the installation's own.
    assert search_path_setting("kasal_a", "kasal") == "kasal_a, public, kasal"


async def test_the_lakebase_engine_also_searches_where_pgvector_lives(monkeypatch):
    from src.db.lakebase_session import LakebaseSessionFactory

    monkeypatch.setenv("KASAL_DB_SCHEMA", "kasal_abc")
    monkeypatch.setenv("KASAL_DB_PGVECTOR_SCHEMA", "kasal")
    factory = LakebaseSessionFactory("test-instance")
    with (
        patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u:p@h/d",
        ),
        patch(
            "src.db.lakebase_session.create_async_engine", return_value=MagicMock()
        ) as cae,
        patch("src.db.lakebase_session.async_sessionmaker"),
        patch("src.db.lakebase_session.event"),
        patch("src.db.lakebase_session.asyncio.create_task"),
    ):
        await factory.create_engine()

    settings = cae.call_args.kwargs["connect_args"]["server_settings"]
    assert settings["search_path"] == "kasal_abc, public, kasal"


async def test_the_lakebase_engine_searches_the_installation_schema_first(monkeypatch):
    from src.db.lakebase_session import LakebaseSessionFactory

    monkeypatch.setenv("KASAL_DB_SCHEMA", "kasal_abc")
    factory = LakebaseSessionFactory("test-instance")
    engine = MagicMock()
    with (
        patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u:p@h/d",
        ),
        patch(
            "src.db.lakebase_session.create_async_engine", return_value=engine
        ) as cae,
        patch("src.db.lakebase_session.async_sessionmaker"),
        patch("src.db.lakebase_session.event"),
        patch("src.db.lakebase_session.asyncio.create_task"),
    ):
        await factory.create_engine()

    settings = cae.call_args.kwargs["connect_args"]["server_settings"]
    assert settings["search_path"] == "kasal_abc, public"


def test_the_lakebase_setup_engine_searches_only_the_installation_schema(
    monkeypatch,
):
    from src.services.databricks.lakebase import service

    monkeypatch.setenv("KASAL_DB_SCHEMA", "kasal_abc")
    with patch("sqlalchemy.ext.asyncio.create_async_engine") as cae:
        service._make_async_lakebase_engine("host.example.com", "u", "t")

    settings = cae.call_args.kwargs["connect_args"]["server_settings"]
    assert settings["search_path"] == "kasal_abc"


# ---------------------------------------------------------------- setup flow


class _Begin:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


async def test_the_lakebase_setup_creates_and_grants_the_installation_schema(
    monkeypatch,
):
    from src.services.databricks.lakebase.schema import LakebaseSchemaService

    monkeypatch.setenv("KASAL_DB_SCHEMA", "team_kasal")
    conn = AsyncMock()
    engine = MagicMock()
    engine.begin = MagicMock(side_effect=lambda: _Begin(conn))

    await LakebaseSchemaService().create_schema_async(engine, "user@example.com")

    statements = [str(call.args[0]) for call in conn.execute.call_args_list]
    assert "CREATE SCHEMA IF NOT EXISTS team_kasal" in statements
    assert any("ON SCHEMA team_kasal" in s for s in statements)
    assert not any(" kasal " in f"{s} " or "SCHEMA kasal" in s for s in statements)


# ---------------------------------------------------------------- memory


async def _initialize_memory(monkeypatch, *, schema_exists: bool) -> tuple[dict, list]:
    from src.services.memory.config import lakebase_service

    monkeypatch.setenv("KASAL_DB_SCHEMA", "kasal_abc")

    async def execute(statement, *_args, **_kwargs):
        found = "vector"  # pgvector present, every other lookup answered
        if "pg_namespace" in str(statement):
            found = 1 if schema_exists else None
        return SimpleNamespace(scalar=lambda: found, one=lambda: (found, found))

    session = MagicMock()
    session.execute = AsyncMock(side_effect=execute)

    @asynccontextmanager
    async def fake_session(**_kwargs):
        yield session

    monkeypatch.setattr(lakebase_service, "get_lakebase_session", fake_session)
    result = await lakebase_service.LakebaseMemoryService(
        instance_name="test"
    ).initialize_tables()
    return result, [str(call.args[0]) for call in session.execute.call_args_list]


async def test_the_memory_table_lives_in_the_installation_schema(monkeypatch):
    result, statements = await _initialize_memory(monkeypatch, schema_exists=False)

    assert result["success"], result["message"]
    assert any("CREATE SCHEMA IF NOT EXISTS kasal_abc" in s for s in statements)
    assert any("kasal_abc.crew_memory" in s for s in statements)
    assert not any("kasal.crew_memory" in s for s in statements)


async def test_an_existing_schema_is_not_created_again(monkeypatch):
    """CREATE SCHEMA IF NOT EXISTS still needs CREATE on the database, which a
    shared owner role acting on an administrator's schema does not have."""
    result, statements = await _initialize_memory(monkeypatch, schema_exists=True)

    assert result["success"], result["message"]
    assert not any("CREATE SCHEMA" in s for s in statements)
    assert any("kasal_abc.crew_memory" in s for s in statements)


# ---------------------------------------------------------------- startup


class _FakeFactory:
    """A Lakebase factory whose engines remember the schemas they were built for."""

    built_for: list[tuple[str, str]] = []

    def __init__(self, instance_name):
        self.instance_name = instance_name
        self._engine = None
        self._session_factory = MagicMock()

    async def create_engine(self):
        _FakeFactory.built_for.append(
            (database_schema(), databricks_app.pgvector_schema())
        )
        conn = MagicMock()
        conn.execute = AsyncMock(return_value=SimpleNamespace(scalar=lambda: 1))
        engine = MagicMock()
        engine.connect = MagicMock(side_effect=lambda: _Begin(conn))
        engine.begin = MagicMock(side_effect=lambda: _Begin(conn))
        self._engine = engine

    async def dispose(self):
        return None


_METADATA = MagicMock(name="Base.metadata")


async def _boot(
    monkeypatch, chosen: str, pgvector: str = "public", role: str | None = None
) -> AsyncMock:
    """Run the Lakebase startup with the database parts faked out."""
    from src.db import lakebase_bootstrap, lakebase_session

    for key, value in _APP.items():
        monkeypatch.setenv(key, value)
    _FakeFactory.built_for = []
    tables = AsyncMock(return_value=())
    monkeypatch.setattr(
        LakebaseAppResource, "from_env", classmethod(lambda cls: cls("h", "d", "u"))
    )
    monkeypatch.setattr(lakebase_session, "LakebaseSessionFactory", _FakeFactory)
    monkeypatch.setattr(lakebase_session, "_lakebase_factory", None)
    _boot.choose = AsyncMock(return_value=chosen)
    _boot.hand_over = AsyncMock()
    with (
        patch(
            "src.db.installation_schema.choose_owner_role",
            AsyncMock(return_value=role),
        ),
        patch("src.db.installation_schema.hand_over_to", _boot.hand_over),
        patch("src.db.installation_schema.choose_installation_schema", _boot.choose),
        patch(
            "src.db.installation_schema.ensure_pgvector",
            AsyncMock(return_value=pgvector),
        ),
        patch("src.db.installation_schema.initialize_installation_tables", tables),
        patch("src.utils.databricks_app_keys.initialize_app_keys", AsyncMock()),
        patch("src.db.engine_state.async_session_factory.activate_lakebase"),
        patch("src.db.lakebase_state.mark_lakebase_activated"),
    ):
        await lakebase_bootstrap.initialize_resource_database(_METADATA)
    return tables


async def test_startup_keeps_an_installation_in_the_kasal_schema_it_owns(monkeypatch):
    tables = await _boot(monkeypatch, chosen="kasal")

    assert databricks_app.database_schema() == "kasal"
    # The first engine was built for the default name, so it is rebuilt.
    assert _FakeFactory.built_for[-1] == ("kasal", "public")
    assert tables.await_args.args[1] == "kasal"
    assert tables.await_args.args[2] is _METADATA


async def test_startup_pins_the_installation_schema_for_children(monkeypatch):
    default = databricks_app.default_database_schema(_APP)

    tables = await _boot(monkeypatch, chosen=default)

    assert default == "kasal_shared"
    assert _FakeFactory.built_for == [(default, "public")]  # no rebuild needed
    assert tables.await_args.args[1] == default
    assert databricks_app.child_environment()["KASAL_DB_SCHEMA"] == default


async def test_startup_offers_the_schema_an_installation_already_owns(monkeypatch):
    """An installation from the schema-per-app release keeps its data."""
    await _boot(monkeypatch, chosen="kasal_shared")

    kwargs = _boot.choose.await_args.kwargs
    assert kwargs["default"] == "kasal_shared"
    assert kwargs["own"] == databricks_app.own_database_schema(_APP)


async def test_without_a_shared_role_startup_acts_as_its_own_role(monkeypatch):
    default = databricks_app.default_database_schema(_APP)

    await _boot(monkeypatch, chosen=default)

    assert databricks_app.database_role() is None
    assert "KASAL_DB_ROLE" not in databricks_app.child_environment()
    assert _boot.choose.await_args.kwargs["shared"] is False
    _boot.hand_over.assert_not_awaited()


async def test_with_a_shared_role_startup_pins_it_for_engines_and_children(monkeypatch):
    """Apps sharing a schema act as its owner role in EVERY process: the engine
    is rebuilt to SET ROLE on each connection, and children inherit the pin."""
    await _boot(monkeypatch, chosen="kasal_shared", role="kasal_owner")

    assert databricks_app.database_role() == "kasal_owner"
    assert databricks_app.child_environment()["KASAL_DB_ROLE"] == "kasal_owner"
    assert databricks_app.database_schema() == "kasal_shared"
    assert _boot.choose.await_args.kwargs["shared"] is True
    # What the app built as itself before the role existed goes to the role.
    assert _boot.hand_over.await_args.args[1] == "kasal_owner"
    # Built once to probe, once more so every connection acts as the role.
    assert len(_FakeFactory.built_for) == 2


async def test_startup_rebuilds_its_engine_when_pgvector_lives_elsewhere(monkeypatch):
    default = databricks_app.default_database_schema(_APP)

    await _boot(monkeypatch, chosen=default, pgvector="kasal")

    assert databricks_app.pgvector_schema() == "kasal"
    assert _FakeFactory.built_for == [(default, "public"), (default, "kasal")]
    assert databricks_app.child_environment()["KASAL_DB_PGVECTOR_SCHEMA"] == "kasal"


# ---------------------------------------------------------------- grants


def test_the_lakebase_setup_grants_on_the_installation_schema(monkeypatch):
    from src.services.databricks.lakebase.permission import LakebasePermissionService

    monkeypatch.setenv("KASAL_DB_SCHEMA", "team_kasal")
    conn = MagicMock()

    LakebasePermissionService().grant_all_permissions_sync(conn, "user@example.com")

    statements = [str(call.args[0]) for call in conn.execute.call_args_list]
    assert any("GRANT ALL ON SCHEMA team_kasal" in s for s in statements)
    assert any("IN SCHEMA team_kasal" in s for s in statements)
    assert not any("SCHEMA kasal " in s for s in statements)
