"""Which PostgreSQL schema an installation builds in, and as which role.

Every Databricks App connects to Lakebase as its own service principal, and
PostgreSQL lets only an object's OWNER alter or index it: no GRANT (and no
Lakebase system role) confers that. With several apps building in one schema as
themselves, the second could not add a column to a table the first had
created, its schema repair failed with ``must be owner of table`` and startup
exited.

By default the apps on a database share the schema ``kasal_shared`` by acting
as one NOLOGIN owner role (:func:`choose_owner_role`, ``utils/databricks_app.py``):
every connection runs ``SET ROLE`` to it (:func:`act_as`), so all of them own,
and can alter, the same objects. That needs the role to exist and each app's
role to be a member WITH SET; ``src/deploy.py`` (or an administrator) sets that
up. Until the role exists an app builds in ``kasal_shared`` as itself, which
needs only what every PostgreSQL grants an app role that "can connect and
create": CREATE on the database. When it later becomes a member it hands what
it owns to the role (:func:`hand_over_to`), so it keeps its data.

With sharing switched off an installation builds in a schema of its own
(``utils/databricks_app.py`` names it), where it owns everything it creates.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from sqlalchemy import MetaData, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.utils.databricks_app import (
    DEFAULT_OWNER_ROLE,
    LEGACY_DATABASE_SCHEMA,
    PGVECTOR_HOME,
    SHARED_DATABASE_SCHEMA,
    DatabricksAppInstallation,
    LakebaseAppResource,
    configured_owner_role,
    database_role,
    database_schema,
    pgvector_schema,
)

if TYPE_CHECKING:  # the self_heal package imports every heal step; keep it lazy
    from sqlalchemy.engine.interfaces import DBAPIConnection
    from sqlalchemy.pool import ConnectionPoolEntry

    from src.db.self_heal.report import HealGap

logger = logging.getLogger(__name__)

_INSUFFICIENT_PRIVILEGE = "42501"


class InstallationSchemaError(RuntimeError):
    """This installation cannot build in its schema. The message says what to do."""


def search_path_setting(schema: str, pgvector: str = PGVECTOR_HOME) -> str:
    """The installation's schema first, so unqualified DDL lands there.

    ``public`` follows, where pgvector's ``vector`` type and operator classes
    belong. When an older release installed pgvector elsewhere (see
    :func:`ensure_pgvector`), that schema comes last, so a table in it can never
    stand in for one of the installation's own.
    """
    order = [schema, PGVECTOR_HOME, pgvector]
    return ", ".join(dict.fromkeys(order))


def installation_search_path() -> str:
    """:func:`search_path_setting` for the schemas this process has pinned."""
    return search_path_setting(database_schema(), pgvector_schema())


async def _pgvector_home(
    conn: AsyncConnection,
) -> tuple[str, str, str, bool] | None:
    """(schema, extension owner, schema owner, this role acts as the extension's
    owner) for pgvector, or None if it is not installed."""
    row = (
        await conn.execute(
            text(
                "SELECT n.nspname, pg_get_userbyid(e.extowner), "
                "pg_get_userbyid(n.nspowner), "
                "pg_has_role(current_user, e.extowner, 'USAGE') FROM pg_extension e "
                "JOIN pg_namespace n ON n.oid = e.extnamespace "
                "WHERE e.extname = 'vector'"
            )
        )
    ).first()
    return (row[0], row[1], row[2], bool(row[3])) if row else None


async def _move_pgvector_home(conn: AsyncConnection, home: str) -> bool:
    """``ALTER EXTENSION vector SET SCHEMA public``, as the extension's owner.

    Only the owner may move an extension, and the move also needs CREATE on
    public (the database owner has it). pgvector is relocatable: columns and
    indexes refer to its type and operator classes by OID, so they keep working.
    Best-effort, in a savepoint: when refused, the caller carries on as before.
    """
    try:
        async with conn.begin_nested():
            await conn.execute(
                text(f"ALTER EXTENSION vector SET SCHEMA {PGVECTOR_HOME}")
            )
    except DBAPIError as error:
        logger.info(
            "Could not move pgvector from %s to %s: %s", home, PGVECTOR_HOME, error.orig
        )
        return False
    logger.info(
        "Moved pgvector from schema %s to %s, where every installation finds it",
        home,
        PGVECTOR_HOME,
    )
    return True


async def ensure_pgvector(conn: AsyncConnection) -> str:
    """Make pgvector usable for this role and return the schema it lives in.

    A plain ``CREATE EXTENSION vector`` installs into the session's CURRENT
    schema, the first on its search path, so a session searching ``kasal`` once
    put pgvector there. Kasal therefore installs it ``WITH SCHEMA public``; when
    this role owns an extension an earlier release left elsewhere, it moves it to
    public; otherwise it uses it where it is. pgvector is not a trusted
    extension: when this role may not install it, or may not use the schema it
    is in, startup stops with the statement that fixes it.
    """
    found = await _pgvector_home(conn)
    if found is None:
        statement = f"CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA {PGVECTOR_HOME}"
        try:
            async with conn.begin_nested():
                await conn.execute(text(statement))
        except DBAPIError as error:
            database, role = await _who(conn)
            raise InstallationSchemaError(
                f"pgvector is not installed in database {database}, and role "
                f"{role} may not install it (it needs a superuser such as "
                f"databricks_superuser). Have the database owner run once: "
                f"{statement};"
            ) from error
        logger.info("Installed pgvector in schema %s", PGVECTOR_HOME)
        return PGVECTOR_HOME
    home, extension_owner, schema_owner, owns_extension = found
    if home != PGVECTOR_HOME and owns_extension:
        if await _move_pgvector_home(conn, home):
            return PGVECTOR_HOME
    usable = await conn.scalar(
        text("SELECT has_schema_privilege(current_user, :s, 'USAGE')"), {"s": home}
    )
    if not usable:
        _, role = await _who(conn)
        raise InstallationSchemaError(
            f"pgvector is installed in schema {home}, which role {role} may not "
            f"use. Either have the extension's owner ({extension_owner}) move it "
            f"to {PGVECTOR_HOME}, where every installation finds it: ALTER "
            f"EXTENSION vector SET SCHEMA {PGVECTOR_HOME}; or have the owner of "
            f'{home} ({schema_owner}) run: GRANT USAGE ON SCHEMA {home} TO "{role}";'
        )
    if home != PGVECTOR_HOME:
        logger.warning(
            "pgvector is installed in schema %s, not %s; this installation "
            "searches %s for it. To keep it where every installation finds it, "
            "its owner can run: ALTER EXTENSION vector SET SCHEMA %s;",
            home,
            PGVECTOR_HOME,
            home,
            PGVECTOR_HOME,
        )
    return str(home)


def set_role_statement(role: str) -> str:
    """``SET ROLE`` for a checked identifier (``utils/databricks_app.py``)."""
    return f'SET ROLE "{role}"'


def act_as(engine: AsyncEngine, role: str) -> None:
    """Make every new connection of ``engine`` act as ``role``.

    Committed straight away: a SET issued inside a transaction is undone by that
    transaction's ROLLBACK, and the pool rolls back every connection it takes
    back. Committed, it holds for the connection's whole life.

    Only ``SET ROLE`` runs here, whoever the login is. The ``REASSIGN OWNED``
    that moves a login's objects to the role is app-only (:func:`hand_over_to`).
    A login that is not a member of the role gets the grant that fixes it.
    """
    from sqlalchemy import event

    statement = set_role_statement(role)
    login = engine.url.username or "the connecting role"

    @event.listens_for(engine.sync_engine, "connect")
    def _set_role(
        dbapi_connection: DBAPIConnection, _connection_record: ConnectionPoolEntry
    ) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(statement)
        except Exception as error:
            raise InstallationSchemaError(
                f"Role {login} may not act as role {role} ({error}). Every Kasal "
                f"connection to this schema acts as {role}. Have an administrator "
                f'of {role} run once: GRANT {role} TO "{login}" WITH INHERIT TRUE, '
                f"SET TRUE;"
            ) from error
        finally:
            cursor.close()
        dbapi_connection.commit()


def lakebase_endpoint_engine(endpoint: str, pg_user: str, token: str) -> AsyncEngine:
    """Async engine for a Lakebase endpoint, scoped to this installation's schema.

    ``search_path`` is set on the connection rather than qualifying every
    statement, so unqualified DDL (which is what the schema self-heal and the
    seeders emit) lands in the installation's schema and not ``public``. Only
    that schema is on the path, so tables an older release left in ``public``
    cannot stand in for the installation's own.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(
        f"postgresql+asyncpg://{pg_user}:{token}@{endpoint}:5432/databricks_postgres",
        echo=False,
        connect_args={
            "ssl": "require",
            "server_settings": {
                "jit": "off",
                "search_path": database_schema(),
            },
        },
    )
    role = database_role()
    if role:
        act_as(engine, role)
    return engine


async def _owner(conn: AsyncConnection, schema: str) -> tuple[str, bool, bool] | None:
    """(owner, owned by this role, usable as owner by this role), or None."""
    row = (
        await conn.execute(
            text(
                "SELECT pg_get_userbyid(nspowner), "
                "pg_get_userbyid(nspowner) = current_user, "
                "pg_has_role(current_user, nspowner, 'USAGE') "
                "FROM pg_namespace WHERE nspname = :schema"
            ),
            {"schema": schema},
        )
    ).first()
    return (row[0], bool(row[1]), bool(row[2])) if row else None


async def choose_owner_role(conn: AsyncConnection, candidate: str | None) -> str | None:
    """The shared owner role this installation acts as, or None to act as itself.

    None when sharing is off or the role does not exist on this database yet:
    the app then builds as its own role. Once the role exists the apps on this
    database act as it, so an app that may not stops with the GRANT that fixes
    it, rather than quietly starting on a schema the others cannot alter.
    """
    if not candidate:
        return None
    exists = await conn.scalar(
        text("SELECT 1 FROM pg_roles WHERE rolname = :role"), {"role": candidate}
    )
    if not exists:
        logger.info(
            "No role %s on this database: this app builds as its own role, and "
            "other apps can share its schema once %s exists and they and this "
            "app are members (src/deploy.py sets that up)",
            candidate,
            candidate,
        )
        return None
    if await conn.scalar(
        text("SELECT pg_has_role(session_user, :role, 'SET')"), {"role": candidate}
    ):
        return candidate
    row = (await conn.execute(text("SELECT current_database(), session_user"))).one()
    raise InstallationSchemaError(
        f"Role {candidate} exists in database {row[0]}, so the apps on it share one "
        f"schema and act as {candidate}, but role {row[1]} may not. Have an "
        f'administrator of {candidate} run once: GRANT {candidate} TO "{row[1]}" '
        f"WITH INHERIT TRUE, SET TRUE; then restart the app."
    )


async def choose_installation_schema(
    conn: AsyncConnection,
    *,
    configured: str | None,
    default: str,
    shared: bool = False,
    own: str | None = None,
) -> str:
    """The schema this installation uses.

    ``KASAL_DB_SCHEMA`` when set. Apps acting as a shared owner role use the
    shared schema. Otherwise ``default`` (the shared schema too, unless sharing
    is off), except when this role already owns the schema an earlier release
    put it in: ``kasal``, or its ``own`` schema. Such an installation keeps its
    data where it is until it acts as the shared role.
    """
    if configured:
        return configured
    if shared:
        return SHARED_DATABASE_SCHEMA
    if default == LEGACY_DATABASE_SCHEMA:
        return default
    legacy = await _owner(conn, LEGACY_DATABASE_SCHEMA)
    if legacy is not None and legacy[1]:
        logger.info(
            "This installation owns the %s schema from an earlier release; "
            "it keeps using it",
            LEGACY_DATABASE_SCHEMA,
        )
        return LEGACY_DATABASE_SCHEMA
    if own and own != default:
        kept = await _owner(conn, own)
        if kept is not None and kept[1]:
            logger.info(
                "This installation owns its schema %s from an earlier release; "
                "it keeps using it until it shares %s as an owner role",
                own,
                SHARED_DATABASE_SCHEMA,
            )
            return own
    if legacy is not None:
        _, role = await _who(conn)
        logger.warning(
            "Schema %s belongs to role %s, not to this installation (role %s), "
            "which uses schema %s instead; the data in %s is left as it is. If %s "
            "holds this installation's data from an earlier release (for example "
            "the app was re-created), have its owner give the schema and its "
            "tables to role %s and restart: Kasal then keeps using %s.",
            LEGACY_DATABASE_SCHEMA,
            legacy[0],
            role,
            default,
            LEGACY_DATABASE_SCHEMA,
            LEGACY_DATABASE_SCHEMA,
            role,
            LEGACY_DATABASE_SCHEMA,
        )
    return default


async def hand_over_to(conn: AsyncConnection, role: str) -> None:
    """Give ``role`` everything this app's own role owns in this database.

    An app that built in the shared schema before the owner role existed owns
    it and its tables, which the apps acting as the role could not alter; a
    connection that missed ``SET ROLE`` leaves an object behind the same way.
    ``REASSIGN OWNED`` needs the privileges of both roles, which a member WITH
    INHERIT has. Run as the app's own role, before ``SET ROLE``.

    App-only. A developer's login owns objects it made for itself (a pgvector
    extension, say), and reassigning them to a shared role is not something a
    local run may do, so this refuses outside Databricks Apps.
    """
    if LakebaseAppResource.from_env() is None:
        raise InstallationSchemaError(
            "hand_over_to runs only inside Databricks Apps: a developer's login "
            "must not reassign the objects it owns to another role"
        )
    owned = await conn.scalar(
        text(
            "SELECT count(*) FROM pg_shdepend d "
            "JOIN pg_database db ON db.oid = d.dbid "
            "JOIN pg_roles r ON r.oid = d.refobjid "
            "WHERE db.datname = current_database() AND d.deptype = 'o' "
            "AND r.rolname = session_user"
        )
    )
    if not owned:
        return
    statement = f'REASSIGN OWNED BY SESSION_USER TO "{role}"'
    try:
        async with conn.begin_nested():
            await conn.execute(text(statement))
    except DBAPIError as error:
        database, me = await _who(conn)
        raise InstallationSchemaError(
            f"Role {me} owns {owned} objects in database {database}, which the "
            f"apps acting as role {role} cannot alter, and could not hand them "
            f"over ({error.orig}). Have a role with the privileges of both run: "
            f'REASSIGN OWNED BY "{me}" TO "{role}";'
        ) from error
    logger.info("Handed this app's %s objects to role %s", owned, role)


def _sqlstate(error: DBAPIError) -> str | None:
    orig = error.orig
    return getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)


async def _who(conn: AsyncConnection) -> tuple[str, str]:
    row = (await conn.execute(text("SELECT current_database(), current_user"))).one()
    return row[0], row[1]


async def _comment(conn: AsyncConnection, schema: str) -> None:
    """Label the schema with its app, since its name is a hash. Best-effort.

    A shared schema is labelled with its role instead: every app would
    otherwise overwrite the label with its own name on each start.
    """
    installation = DatabricksAppInstallation.from_env()
    if not installation.hosted:
        return
    role = database_role()
    label = (
        f"Kasal shared schema: apps act as role {role}"
        if role
        else (
            f"Kasal installation: Databricks App {installation.app_name}, "
            f"workspace {installation.workspace_id}"
        )
    ).replace("'", "''")
    try:
        async with conn.begin_nested():
            await conn.execute(text(f"COMMENT ON SCHEMA {schema} IS '{label}'"))
    except DBAPIError as error:
        logger.info("Could not label schema %s: %s", schema, error.orig)


async def prepare_installation_schema(conn: AsyncConnection, schema: str) -> None:
    """Create ``schema`` if needed, and make sure this role can build in it.

    ``schema`` is a checked identifier (``utils/databricks_app.py``), so it is
    safe to put in the statement. Raises :class:`InstallationSchemaError` with
    the fix when the role may not create schemas, or when the schema belongs to
    a role whose tables this one cannot alter.

    Looks before creating: PostgreSQL checks CREATE on the database even for
    ``CREATE SCHEMA IF NOT EXISTS``, and a shared owner role whose schema an
    administrator created need not have it.
    """
    owner = await _owner(conn, schema)
    if owner is None:
        try:
            async with conn.begin_nested():
                await conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        except DBAPIError as error:
            if _sqlstate(error) != _INSUFFICIENT_PRIVILEGE:
                raise
            database, role = await _who(conn)
            if database_role():
                fix = (
                    f"have an administrator of {role} run: CREATE SCHEMA {schema} "
                    f"AUTHORIZATION {role};"
                )
            else:
                fix = (
                    "give the app's Database resource the 'Can connect and create' "
                    "permission, or have the database owner run: GRANT CREATE ON "
                    f'DATABASE "{database}" TO "{role}";'
                )
            raise InstallationSchemaError(
                f"Role {role} may not create schemas in database {database}: {fix}"
            ) from error
        owner = await _owner(conn, schema)
    if owner is not None and not owner[2]:
        _, role = await _who(conn)
        if schema == SHARED_DATABASE_SCHEMA and not database_role():
            sharer = configured_owner_role() or DEFAULT_OWNER_ROLE
            raise InstallationSchemaError(
                f"Schema {schema} belongs to role {owner[0]}, another app's, so "
                f"role {role} cannot change its tables. Apps share it by acting as "
                f"one owner role: deploy them with src/deploy.py (lakebase.shared, "
                f"the default), which creates role {sharer} and makes "
                f"each app a member; the app that owns {schema} hands it to the "
                f"role when it next starts. Or set KASAL_DB_OWNER_ROLE to an empty "
                f"value for a schema of this app's own."
            )
        raise InstallationSchemaError(
            f"Schema {schema} belongs to role {owner[0]}, so role {role} cannot "
            f"change its tables (PostgreSQL lets only an object's owner alter it). "
            f"Leave KASAL_DB_SCHEMA unset so this installation uses its default "
            f"schema, or have an administrator make {role} the owner of {schema} "
            f"and everything in it."
        )
    await _comment(conn, schema)


async def initialize_installation_tables(
    conn: AsyncConnection, schema: str, metadata: MetaData
) -> tuple[HealGap, ...]:
    """Startup's table work for one installation, in the caller's transaction.

    The connection's search path must start with ``schema``
    (:func:`search_path_setting`): the schema repair emits unqualified DDL.
    ``metadata`` is the models' ``Base.metadata``, passed in because ``db`` does
    not import the models. Returns the repair steps that did not apply.
    """
    from src.db.self_heal import run_schema_self_heal

    # Replicas of one installation start together: one at a time builds the
    # schema. Held until the caller's transaction ends.
    await conn.execute(
        text("SELECT pg_advisory_xact_lock(hashtext(:schema))"), {"schema": schema}
    )
    await prepare_installation_schema(conn, schema)
    # Create and look for tables IN the schema. Left unqualified, create_all
    # treats a same-named table visible further down the search path (public,
    # where older releases kept theirs) as already there and skips its own.
    await conn.run_sync(
        lambda sync: metadata.create_all(
            sync.execution_options(schema_translate_map={None: schema})
        )
    )
    return await run_schema_self_heal(conn, metadata=metadata)
