"""Several installations on ONE PostgreSQL database, each as its own role.

What a deployed app saw: every Databricks App connects as its own service
principal. With all of them in the shared ``kasal`` schema, the second app could
not ALTER (or index) a table the first one had created, because PostgreSQL lets
only an object's owner do that. Its schema repair failed with ``must be owner of
table``, the memory setup failed, and startup exited ("Some tables failed to
initialize").

These tests reproduce that setup on a real server: two login roles that may only
connect to the database and create schemas in it (the Lakebase "Can connect and
create" grant), no CREATE on ``public`` (the PostgreSQL 15+ default) and pgvector
installed by an administrator. They need ``KASAL_TEST_POSTGRES_URL`` (an asyncpg
URL for a role that may create databases and roles) and skip without it.
"""

import logging
import os
import uuid
from contextlib import asynccontextmanager
from typing import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

import src.models.all_models  # noqa: F401 — register every table on Base.metadata
from src.db.installation_schema import (
    InstallationSchemaError,
    choose_installation_schema,
    ensure_pgvector,
    initialize_installation_tables,
    prepare_installation_schema,
    search_path_setting,
)
from src.db.self_heal import report
from src.services.memory.config import lakebase_service

_PG_URL = os.environ.get("KASAL_TEST_POSTGRES_URL", "")
_PASSWORD = "kasal-test"  # throwaway roles on a throwaway database


@pytest.fixture(autouse=True)
def _fresh_heal_reports(monkeypatch):
    """The heal pass keeps its report process-wide; never leak one to other tests."""
    monkeypatch.setattr(report, "_last_reports", {})


class _Database:
    """A fresh database plus helpers to act as one installation's role on it."""

    def __init__(
        self, admin: AsyncEngine, inspect: AsyncEngine, url: URL, tag: str
    ) -> None:
        self.admin = admin  # the server's maintenance database: roles, grants
        self.inspect = inspect  # the test database, as the administrator
        self.url = url
        self.tag = tag
        self.roles: list[str] = []

    async def role(self, name: str, *, create: bool = True) -> str:
        """A login role like an app's service principal on Lakebase."""
        role = f"app_{name}_{self.tag}"
        privileges = "CONNECT, CREATE" if create else "CONNECT"
        async with self.admin.connect() as conn:
            await conn.exec_driver_sql(
                f"CREATE ROLE {role} LOGIN PASSWORD '{_PASSWORD}'"
            )
            await conn.exec_driver_sql(
                f'GRANT {privileges} ON DATABASE "{self.url.database}" TO {role}'
            )
        self.roles.append(role)
        return role

    @asynccontextmanager
    async def engine_as(
        self, role: str, schema: str, pgvector: str = "public"
    ) -> AsyncIterator[AsyncEngine]:
        """Connections as ``role`` with Kasal's search path for ``schema``."""
        engine = create_async_engine(
            self.url.set(username=role, password=_PASSWORD),
            poolclass=NullPool,
            connect_args={
                "server_settings": {
                    "search_path": search_path_setting(schema, pgvector)
                }
            },
        )
        try:
            yield engine
        finally:
            await engine.dispose()

    async def owners(self, schema: str) -> set[str]:
        """Who owns the tables, sequences, indexes and types in ``schema``."""
        async with self.inspect.connect() as conn:
            rows = await conn.execute(
                text(
                    "SELECT pg_get_userbyid(c.relowner) FROM pg_class c "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = :s "
                    "UNION SELECT pg_get_userbyid(t.typowner) FROM pg_type t "
                    "JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = :s"
                ),
                {"s": schema},
            )
            return {row[0] for row in rows}

    async def tables(self, schema: str) -> set[str]:
        async with self.inspect.connect() as conn:
            rows = await conn.execute(
                text("SELECT tablename FROM pg_tables WHERE schemaname = :s"),
                {"s": schema},
            )
            return {row[0] for row in rows}


@asynccontextmanager
async def _fresh_database(*, pgvector: bool) -> AsyncIterator[_Database]:
    if not _PG_URL:
        pytest.skip("KASAL_TEST_POSTGRES_URL is not set; no PostgreSQL to test on")
    admin = create_async_engine(
        _PG_URL, isolation_level="AUTOCOMMIT", poolclass=NullPool
    )
    tag = uuid.uuid4().hex[:10]
    name = f"kasal_inst_{tag}"
    async with admin.connect() as conn:
        await conn.exec_driver_sql(f'CREATE DATABASE "{name}"')
    url = make_url(_PG_URL).set(database=name)
    setup = create_async_engine(url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    async with setup.connect() as conn:
        # As on Lakebase: an administrator installs pgvector once per database,
        # and ordinary roles may not create objects in public.
        if pgvector:
            await conn.exec_driver_sql("CREATE EXTENSION IF NOT EXISTS vector")
        await conn.exec_driver_sql("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
    database = _Database(admin, setup, url, tag)
    try:
        yield database
    finally:
        await setup.dispose()
        async with admin.connect() as conn:
            await conn.exec_driver_sql(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            for role in database.roles:
                await conn.exec_driver_sql(f"DROP ROLE IF EXISTS {role}")
        await admin.dispose()


@pytest.fixture
async def db() -> AsyncIterator[_Database]:
    """pgvector installed in public by an administrator, as usual."""
    async with _fresh_database(pgvector=True) as database:
        yield database


@pytest.fixture
async def bare_db() -> AsyncIterator[_Database]:
    """No pgvector yet: each test installs it where it needs it, or not at all."""
    async with _fresh_database(pgvector=False) as database:
        yield database


async def _start(
    db: _Database, role: str, schema: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[tuple, dict]:
    """What an installation does at startup: pgvector, its tables, its memory table.

    Startup pins the chosen schema in ``KASAL_DB_SCHEMA`` and pgvector's in
    ``KASAL_DB_PGVECTOR_SCHEMA``, so every later lookup agrees with them; the
    memory service reads them from there.
    """
    async with db.engine_as(role, schema) as probe_engine:
        async with probe_engine.begin() as conn:
            pgvector = await ensure_pgvector(conn)
    monkeypatch.setenv("KASAL_DB_SCHEMA", schema)
    monkeypatch.setenv("KASAL_DB_PGVECTOR_SCHEMA", pgvector)
    async with db.engine_as(role, schema, pgvector) as engine:
        async with engine.begin() as conn:
            gaps = await initialize_installation_tables(conn, schema)

        @asynccontextmanager
        async def session_on_engine(**_kwargs):
            async with AsyncSession(engine) as session:
                try:
                    yield session
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise

        monkeypatch.setattr(lakebase_service, "get_lakebase_session", session_on_engine)
        memory = await lakebase_service.LakebaseMemoryService(
            instance_name="test"
        ).initialize_tables()
    return gaps, memory


async def test_two_installations_on_one_database_both_start(db, monkeypatch):
    first, second = await db.role("a"), await db.role("b")

    first_gaps, first_memory = await _start(db, first, "kasal_first", monkeypatch)
    second_gaps, second_memory = await _start(db, second, "kasal_second", monkeypatch)

    assert first_gaps == () and second_gaps == ()
    assert first_memory["success"], first_memory["message"]
    assert second_memory["success"], second_memory["message"]
    assert {"agents", "chat_sessions", "crew_memory"} <= await db.tables("kasal_second")
    # Each installation owns everything in its schema, so it can always alter it.
    assert await db.owners("kasal_first") == {first}
    assert await db.owners("kasal_second") == {second}


async def test_nothing_is_created_in_public(db, monkeypatch):
    role = await db.role("a")

    await _start(db, role, "kasal_only", monkeypatch)

    assert role not in await db.owners("public")


async def test_restarting_an_installation_is_a_no_op(db, monkeypatch):
    role = await db.role("a")
    await _start(db, role, "kasal_again", monkeypatch)

    gaps, memory = await _start(db, role, "kasal_again", monkeypatch)

    assert gaps == ()
    assert memory["success"], memory["message"]


async def test_a_schema_owned_by_another_installation_is_refused_clearly(
    db, monkeypatch
):
    first, second = await db.role("a"), await db.role("b")
    await _start(db, first, "kasal", monkeypatch)

    async with db.engine_as(second, "kasal") as engine:
        async with engine.begin() as conn:
            with pytest.raises(InstallationSchemaError) as refused:
                await prepare_installation_schema(conn, "kasal")

    message = str(refused.value)
    assert first in message and "KASAL_DB_SCHEMA" in message


async def test_without_create_on_the_database_the_error_names_the_grant(db):
    role = await db.role("c", create=False)

    async with db.engine_as(role, "kasal_c") as engine:
        async with engine.begin() as conn:
            with pytest.raises(
                InstallationSchemaError, match="GRANT CREATE ON DATABASE"
            ):
                await prepare_installation_schema(conn, "kasal_c")


async def test_an_installation_that_owns_the_kasal_schema_keeps_using_it(
    db, caplog, monkeypatch
):
    """Installed before this change: its data stays where it is."""
    first, second = await db.role("a"), await db.role("b")
    await _start(db, first, "kasal", monkeypatch)

    async with db.engine_as(first, "kasal") as engine:
        async with engine.connect() as conn:
            kept = await choose_installation_schema(
                conn, configured=None, default="kasal_aaaaaaaaaaaaaaaa"
            )
    with caplog.at_level(logging.WARNING):
        async with db.engine_as(second, "kasal") as engine:
            async with engine.connect() as conn:
                own = await choose_installation_schema(
                    conn, configured=None, default="kasal_bbbbbbbbbbbbbbbb"
                )

    assert kept == "kasal"
    assert own == "kasal_bbbbbbbbbbbbbbbb"
    assert any(first in r.getMessage() for r in caplog.records)


async def test_a_configured_schema_is_used_as_given(db):
    role = await db.role("a")

    async with db.engine_as(role, "kasal") as engine:
        async with engine.connect() as conn:
            chosen = await choose_installation_schema(
                conn, configured="team_kasal", default="kasal_aaaaaaaaaaaaaaaa"
            )

    assert chosen == "team_kasal"


async def test_kasal_tables_left_in_public_do_not_stand_in_for_its_own(db, monkeypatch):
    """Older releases put tables in public. The search path still reaches public
    (for pgvector), so an existence check by visibility would find those tables
    and skip creating the installation's own."""
    role = await db.role("a")
    async with db.inspect.connect() as conn:
        await conn.exec_driver_sql("CREATE TABLE public.agents (id text PRIMARY KEY)")
        await conn.exec_driver_sql("GRANT ALL ON public.agents TO PUBLIC")

    gaps, memory = await _start(db, role, "kasal_own", monkeypatch)

    assert gaps == ()
    assert memory["success"], memory["message"]
    assert "agents" in await db.tables("kasal_own")
    assert await db.owners("kasal_own") == {role}


# ---------------------------------------------------------------- pgvector


async def _install_pgvector_in(db: _Database, schema: str, owner: str) -> None:
    """What an older release did: CREATE EXTENSION from a session whose search
    path began with ``kasal``, so pgvector landed there instead of in public."""
    async with db.inspect.connect() as conn:
        await conn.exec_driver_sql(f"CREATE SCHEMA {schema} AUTHORIZATION {owner}")
        await conn.exec_driver_sql(f"CREATE EXTENSION vector WITH SCHEMA {schema}")


async def test_pgvector_in_another_schema_the_app_may_use_is_found(
    bare_db, monkeypatch
):
    first, second = await bare_db.role("a"), await bare_db.role("b")
    await _install_pgvector_in(bare_db, "kasal", first)
    async with bare_db.inspect.connect() as conn:
        await conn.exec_driver_sql(f"GRANT USAGE ON SCHEMA kasal TO {second}")

    gaps, memory = await _start(bare_db, second, "kasal_second", monkeypatch)

    assert gaps == ()
    assert memory["success"], memory["message"]
    assert {"documentation_embeddings", "crew_memory"} <= await bare_db.tables(
        "kasal_second"
    )
    assert await bare_db.owners("kasal_second") == {second}


async def test_pgvector_in_a_schema_the_app_cannot_use_is_refused_with_the_fix(
    bare_db, monkeypatch
):
    first, second = await bare_db.role("a"), await bare_db.role("b")
    await _install_pgvector_in(bare_db, "kasal", first)

    with pytest.raises(InstallationSchemaError) as refused:
        await _start(bare_db, second, "kasal_second", monkeypatch)

    message = str(refused.value)
    assert "ALTER EXTENSION vector SET SCHEMA public;" in message
    assert f'GRANT USAGE ON SCHEMA kasal TO "{second}";' in message


async def test_missing_pgvector_the_app_cannot_install_names_the_command(
    bare_db, monkeypatch
):
    role = await bare_db.role("a")

    with pytest.raises(
        InstallationSchemaError,
        match="CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;",
    ):
        await _start(bare_db, role, "kasal_a", monkeypatch)


async def test_missing_pgvector_goes_in_public_whatever_the_search_path(bare_db):
    """A role that may install it (here the administrator) puts it in public, not
    in the first schema its session happens to search."""
    admin = create_async_engine(bare_db.url, poolclass=NullPool)
    try:
        async with admin.begin() as conn:
            await conn.exec_driver_sql("CREATE SCHEMA kasal_admin")
            await conn.exec_driver_sql("SET LOCAL search_path TO kasal_admin, public")
            installed = await ensure_pgvector(conn)
            home = await conn.scalar(
                text(
                    "SELECT extnamespace::regnamespace::text FROM pg_extension "
                    "WHERE extname = 'vector'"
                )
            )
    finally:
        await admin.dispose()

    assert installed == "public"
    assert home == "public"


async def _pgvector_home_of(db: _Database) -> str:
    async with db.inspect.connect() as conn:
        return await conn.scalar(
            text(
                "SELECT extnamespace::regnamespace::text FROM pg_extension "
                "WHERE extname = 'vector'"
            )
        )


async def test_the_installation_that_owns_pgvector_moves_it_to_public(
    bare_db, monkeypatch
):
    """Only an extension's owner may move it (no GRANT confers that). When this
    installation is the owner, as the app that once installed it from a session
    searching ``kasal`` is, startup moves it to public, and then every other
    installation finds it there without any grant on ``kasal``."""
    owner, other = await bare_db.role("a"), await bare_db.role("b")
    async with bare_db.inspect.connect() as conn:
        await conn.exec_driver_sql(
            f'ALTER DATABASE "{bare_db.url.database}" OWNER TO {owner}'
        )
        await conn.exec_driver_sql(f"ALTER ROLE {owner} SUPERUSER")  # just to install
    async with bare_db.engine_as(owner, "kasal") as engine:
        async with engine.begin() as conn:
            await conn.exec_driver_sql("CREATE SCHEMA kasal")
            await conn.exec_driver_sql("CREATE EXTENSION vector WITH SCHEMA kasal")
    async with bare_db.inspect.connect() as conn:
        await conn.exec_driver_sql(f"ALTER ROLE {owner} NOSUPERUSER")

    owner_gaps, owner_memory = await _start(bare_db, owner, "kasal_own", monkeypatch)

    assert owner_gaps == ()
    assert owner_memory["success"], owner_memory["message"]
    assert await _pgvector_home_of(bare_db) == "public"

    other_gaps, other_memory = await _start(bare_db, other, "kasal_other", monkeypatch)

    assert other_gaps == ()
    assert other_memory["success"], other_memory["message"]


async def test_an_owner_that_may_not_move_pgvector_uses_it_where_it_is(
    bare_db, monkeypatch
):
    """Moving also needs CREATE on public. Refused, the move rolls back alone
    and startup uses pgvector where it is."""
    owner = await bare_db.role("a")  # owns the extension, not the database
    async with bare_db.inspect.connect() as conn:
        await conn.exec_driver_sql(f"ALTER ROLE {owner} SUPERUSER")  # just to install
    async with bare_db.engine_as(owner, "kasal") as engine:
        async with engine.begin() as conn:
            await conn.exec_driver_sql("CREATE SCHEMA kasal")
            await conn.exec_driver_sql("CREATE EXTENSION vector WITH SCHEMA kasal")
    async with bare_db.inspect.connect() as conn:
        await conn.exec_driver_sql(f"ALTER ROLE {owner} NOSUPERUSER")

    gaps, memory = await _start(bare_db, owner, "kasal_own", monkeypatch)

    assert gaps == ()
    assert memory["success"], memory["message"]
    assert await _pgvector_home_of(bare_db) == "kasal"
