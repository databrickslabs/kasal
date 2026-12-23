"""Several apps sharing ONE schema, each as its own role, acting as one owner role.

The per-installation schema keeps apps apart. Apps that must SHARE data (a
horizontally scaled Kasal, or several apps over one database) instead act as a
NOLOGIN owner role that each app's role may SET ROLE to, so every object has one
owner all of them can alter. These tests run that on a real server, with the
same Lakebase-like setup as ``test_installation_schema_on_postgres.py``: app
login roles that may only connect and create schemas, no CREATE on ``public``,
pgvector installed by an administrator. They need ``KASAL_TEST_POSTGRES_URL``
and skip without it.
"""

from contextlib import asynccontextmanager
from typing import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

import src.models.all_models  # noqa: F401 — register every table on Base.metadata
from src.core.databricks_app import SHARED_DATABASE_SCHEMA, LakebaseAppResource
from src.db.installation_schema import (
    InstallationSchemaError,
    act_as,
    choose_installation_schema,
    choose_owner_role,
    ensure_pgvector,
    hand_over_to,
    initialize_installation_tables,
    prepare_installation_schema,
    search_path_setting,
)
from src.services.memory.config import lakebase_service
from tests.unit.db.test_installation_schema_on_postgres import (
    _PASSWORD,
    _Database,
    _fresh_database,
    _fresh_heal_reports,  # noqa: F401 — autouse: keep heal reports per test
    _start,
)


@pytest.fixture
async def db() -> AsyncIterator[_Database]:
    async with _fresh_database(pgvector=True) as database:
        yield database


async def _owner_role(
    db: _Database, *members: str, schema: str | None = None, create_db: bool = False
) -> str:
    """What an administrator sets up once: the role, its members, maybe its schema."""
    role = f"kasal_owner_{db.tag}"
    async with db.admin.connect() as conn:
        await conn.exec_driver_sql(f"CREATE ROLE {role} NOLOGIN")
        for member in members:
            await conn.exec_driver_sql(
                f"GRANT {role} TO {member} WITH INHERIT TRUE, SET TRUE"
            )
        if create_db:
            await conn.exec_driver_sql(
                f'GRANT CREATE ON DATABASE "{db.url.database}" TO {role}'
            )
    if schema:
        async with db.inspect.connect() as conn:
            await conn.exec_driver_sql(f"CREATE SCHEMA {schema} AUTHORIZATION {role}")
    db.roles.append(role)
    return role


def _inside_databricks_apps(monkeypatch: pytest.MonkeyPatch) -> None:
    """The steps that run only in an app (hand_over_to) are run as one."""
    monkeypatch.setattr(
        LakebaseAppResource,
        "from_env",
        classmethod(lambda cls: cls("host", "database", "user")),
    )


@asynccontextmanager
async def _engine(
    db: _Database, login: str, schema: str, role: str, **pool
) -> AsyncIterator[AsyncEngine]:
    """Connections as the app's ``login`` role, acting as ``role``."""
    engine = create_async_engine(
        db.url.set(username=login, password=_PASSWORD),
        connect_args={"server_settings": {"search_path": search_path_setting(schema)}},
        **pool,
    )
    act_as(engine, role)
    try:
        yield engine
    finally:
        await engine.dispose()


async def _start_shared(
    db: _Database, login: str, schema: str, role: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[tuple, dict]:
    """An app's startup in shared mode: pgvector, the tables, the memory table."""
    monkeypatch.setenv("KASAL_DB_ROLE", role)
    monkeypatch.setenv("KASAL_DB_SCHEMA", schema)
    async with _engine(db, login, schema, role) as engine:
        async with engine.begin() as conn:
            pgvector = await ensure_pgvector(conn)
        monkeypatch.setenv("KASAL_DB_PGVECTOR_SCHEMA", pgvector)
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


async def test_two_apps_share_one_schema_and_both_start(db, monkeypatch):
    first, second = await db.role("a"), await db.role("b")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, first, second, schema=schema)

    first_gaps, first_memory = await _start_shared(db, first, schema, role, monkeypatch)
    second_gaps, second_memory = await _start_shared(
        db, second, schema, role, monkeypatch
    )

    assert first_gaps == () and second_gaps == ()
    assert first_memory["success"], first_memory["message"]
    assert second_memory["success"], second_memory["message"]
    assert {"agents", "chat_sessions", "crew_memory"} <= await db.tables(schema)
    # ONE owner, and not either app: neither can strand the other.
    assert await db.owners(schema) == {role}


async def test_the_second_app_can_add_a_column_the_first_app_created_the_table_for(
    db, monkeypatch
):
    """The original failure: an upgrade's self-heal in another app hit
    'must be owner of table'. Acting as the shared owner, it adds the column."""
    first, second = await db.role("a"), await db.role("b")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, first, second, schema=schema)
    await _start_shared(db, first, schema, role, monkeypatch)
    async with db.inspect.connect() as conn:
        await conn.exec_driver_sql(
            f"ALTER TABLE {schema}.publications DROP COLUMN conversational"
        )
        await conn.commit()

    gaps, _ = await _start_shared(db, second, schema, role, monkeypatch)

    assert gaps == ()
    async with db.inspect.connect() as conn:
        found = await conn.scalar(
            text(
                "SELECT 1 FROM information_schema.columns WHERE table_schema = :s "
                "AND table_name = 'publications' AND column_name = 'conversational'"
            ),
            {"s": schema},
        )
    assert found == 1


async def test_a_table_created_at_runtime_by_one_app_is_altered_by_another(db):
    first, second = await db.role("a"), await db.role("b")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, first, second, schema=schema)

    async with _engine(db, first, schema, role) as engine:
        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE runtime_made (id int)"))
    async with _engine(db, second, schema, role) as engine:
        async with engine.begin() as conn:
            await conn.execute(text("ALTER TABLE runtime_made ADD COLUMN note text"))
            await conn.execute(
                text("CREATE INDEX ix_runtime_made ON runtime_made (id)")
            )

    assert await db.owners(schema) == {role}


async def test_the_role_survives_the_pool_rolling_a_connection_back(db):
    """The pool rolls back every connection it takes back; a SET inside that
    transaction would be undone with it, and objects would get the app's owner."""
    login = await db.role("a")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, login, schema=schema)

    async with _engine(db, login, schema, role, pool_size=1, max_overflow=0) as engine:
        with pytest.raises(RuntimeError):
            async with engine.connect() as conn:
                assert await conn.scalar(text("SELECT current_user")) == role
                raise RuntimeError("roll this connection back")
        async with engine.connect() as conn:  # the same pooled connection
            assert await conn.scalar(text("SELECT current_user")) == role


async def test_no_owner_role_means_a_schema_of_its_own(db):
    login = await db.role("a")
    async with _engine(db, login, "kasal_x", login) as engine:
        async with engine.connect() as conn:
            assert await choose_owner_role(conn, f"kasal_owner_{db.tag}") is None
            assert await choose_owner_role(conn, None) is None


async def test_a_member_acts_as_the_role(db):
    login = await db.role("a")
    role = await _owner_role(db, login)
    engine = create_async_engine(db.url.set(username=login, password=_PASSWORD))
    try:
        async with engine.connect() as conn:
            assert await choose_owner_role(conn, role) == role
    finally:
        await engine.dispose()


async def test_an_app_that_is_not_a_member_is_told_the_grant(db):
    """Once the role exists the apps share; quietly starting on an empty schema
    of its own is exactly the 'my history is gone' symptom."""
    member, outsider = await db.role("a"), await db.role("b")
    role = await _owner_role(db, member)
    engine = create_async_engine(db.url.set(username=outsider, password=_PASSWORD))
    try:
        async with engine.connect() as conn:
            with pytest.raises(InstallationSchemaError) as err:
                await choose_owner_role(conn, role)
    finally:
        await engine.dispose()
    assert f'GRANT {role} TO "{outsider}" WITH INHERIT TRUE, SET TRUE' in str(err.value)


async def test_an_existing_shared_schema_needs_no_create_on_the_database(
    db, monkeypatch
):
    """An administrator created the schema; the role itself may not create
    schemas, and CREATE SCHEMA IF NOT EXISTS would still be refused for that."""
    login = await db.role("a")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, login, schema=schema)
    monkeypatch.setenv("KASAL_DB_ROLE", role)

    async with _engine(db, login, schema, role) as engine:
        async with engine.begin() as conn:
            await prepare_installation_schema(conn, schema)


async def test_a_missing_shared_schema_names_who_must_create_it(db, monkeypatch):
    login = await db.role("a")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, login)  # no schema, no CREATE on the database
    monkeypatch.setenv("KASAL_DB_ROLE", role)

    async with _engine(db, login, schema, role) as engine:
        async with engine.begin() as conn:
            with pytest.raises(InstallationSchemaError) as err:
                await prepare_installation_schema(conn, schema)
    assert f"CREATE SCHEMA {schema} AUTHORIZATION {role}" in str(err.value)


async def test_with_create_on_the_database_the_role_creates_the_schema(db, monkeypatch):
    login = await db.role("a")
    schema = f"kasal_shared_{db.tag}"
    role = await _owner_role(db, login, create_db=True)
    monkeypatch.setenv("KASAL_DB_ROLE", role)

    async with _engine(db, login, schema, role) as engine:
        async with engine.begin() as conn:
            await prepare_installation_schema(conn, schema)

    assert await db.owners(schema) <= {role}
    async with db.inspect.connect() as conn:
        owner = await conn.scalar(
            text(
                "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s"
            ),
            {"s": schema},
        )
    assert owner == role


# --- the default before the owner role exists ----------------------------------


async def _schema_owner(db: _Database, schema: str) -> str:
    async with db.inspect.connect() as conn:
        owner: str = await conn.scalar(
            text(
                "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s"
            ),
            {"s": schema},
        )
    return owner


async def test_an_app_that_built_alone_hands_its_schema_to_the_role_and_keeps_its_data(
    db, monkeypatch
):
    """Deployed without the role (the Apps UI, say), the app builds the shared
    schema as itself. Once the role exists and both apps are members, it hands
    over what it owns at its next start, and the second app shares its data."""
    first, second = await db.role("a"), await db.role("b")
    schema = f"kasal_shared_{db.tag}"
    _inside_databricks_apps(monkeypatch)
    gaps, _ = await _start(db, first, schema, monkeypatch)  # as itself
    assert gaps == ()
    async with db.engine_as(first, schema) as engine:
        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE history (note text)"))
            await conn.execute(text("INSERT INTO history VALUES ('kept')"))
    role = await _owner_role(db, first, second)

    async with db.engine_as(first, schema) as engine:
        async with engine.begin() as conn:
            await hand_over_to(conn, role)
            await hand_over_to(conn, role)  # nothing left: does nothing

    assert await db.owners(schema) == {role}
    assert await _schema_owner(db, schema) == role
    first_gaps, _ = await _start_shared(db, first, schema, role, monkeypatch)
    second_gaps, _ = await _start_shared(db, second, schema, role, monkeypatch)
    assert first_gaps == () and second_gaps == ()
    async with _engine(db, second, schema, role) as engine:
        async with engine.begin() as conn:
            await conn.execute(text("ALTER TABLE history ADD COLUMN at timestamptz"))
            assert await conn.scalar(text("SELECT note FROM history")) == "kept"


async def test_a_member_without_inherit_is_told_who_can_hand_over(db, monkeypatch):
    _inside_databricks_apps(monkeypatch)
    login = await db.role("a")
    schema = f"kasal_shared_{db.tag}"
    await _start(db, login, schema, monkeypatch)
    role = f"kasal_owner_{db.tag}"
    async with db.admin.connect() as conn:
        await conn.exec_driver_sql(f"CREATE ROLE {role} NOLOGIN")
        await conn.exec_driver_sql(
            f"GRANT {role} TO {login} WITH INHERIT FALSE, SET TRUE"
        )
    db.roles.append(role)

    async with db.engine_as(login, schema) as engine:
        async with engine.begin() as conn:
            with pytest.raises(InstallationSchemaError) as err:
                await hand_over_to(conn, role)
    assert f'REASSIGN OWNED BY "{login}" TO "{role}"' in str(err.value)


async def test_without_the_role_a_second_app_is_told_how_to_share(db, monkeypatch):
    first, second = await db.role("a"), await db.role("b")
    monkeypatch.delenv("KASAL_DB_ROLE", raising=False)
    await _start(db, first, SHARED_DATABASE_SCHEMA, monkeypatch)

    async with db.engine_as(second, SHARED_DATABASE_SCHEMA) as engine:
        async with engine.begin() as conn:
            with pytest.raises(InstallationSchemaError) as err:
                await prepare_installation_schema(conn, SHARED_DATABASE_SCHEMA)
    message = str(err.value)
    assert first in message and "src/deploy.py" in message
    assert "KASAL_DB_OWNER_ROLE" in message


async def test_an_installation_keeps_the_schema_of_its_own_it_already_has(
    db, monkeypatch
):
    """From the schema-per-app release: its data stays where it is, until it
    acts as the shared role."""
    first, second = await db.role("a"), await db.role("b")
    own = f"kasal_{db.tag}"
    await _start(db, first, own, monkeypatch)

    async def chosen(login: str, mine: str, shared: bool = False) -> str:
        async with db.engine_as(login, SHARED_DATABASE_SCHEMA) as engine:
            async with engine.connect() as conn:
                return await choose_installation_schema(
                    conn,
                    configured=None,
                    default=SHARED_DATABASE_SCHEMA,
                    shared=shared,
                    own=mine,
                )

    assert await chosen(first, own) == own
    assert await chosen(second, f"kasal_other_{db.tag}") == SHARED_DATABASE_SCHEMA
    assert await chosen(first, own, shared=True) == SHARED_DATABASE_SCHEMA
