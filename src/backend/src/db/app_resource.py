"""Connect to the exact Lakebase database selected in Databricks Apps resources."""

import asyncio
import logging
import re
import uuid
from typing import TYPE_CHECKING, Any

from sqlalchemy.engine import URL

from src.core.databricks_app import DatabricksAppInstallation, LakebaseAppResource

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncEngine

    from src.db.lakebase_session import LakebaseSessionFactory

logger = logging.getLogger(__name__)

_ENDPOINT_PATH = re.compile(r"projects/[^/]+/branches/[^/]+/endpoints/[^/]+")
_BRANCH_PATH = re.compile(r"projects/[^/]+/branches/[^/]+")
_DATABASE_PATH = re.compile(r"(projects/[^/]+/branches/[^/]+)/databases/[^/]+")


def _database_resource(app: Any) -> Any:
    """PG* variables describe the first database; require an unambiguous binding."""
    databases = [
        item
        for item in app.resources or []
        if getattr(item, "database", None) or getattr(item, "postgres", None)
    ]
    if not databases:
        raise ValueError(
            "No Lakebase Database resource is attached to this Databricks App. "
            "Attach the database and redeploy so PG connection settings are refreshed."
        )
    if len(databases) != 1:
        raise ValueError(
            "Multiple Lakebase Database resources are attached. Kasal requires "
            "exactly one because Databricks injects PG settings for the first database only."
        )
    item = databases[0]
    if item.database and item.postgres:
        raise ValueError(
            "The Lakebase resource has both database and postgres metadata; configure one resource type"
        )
    return item


async def _autoscaling_endpoint(
    client: Any, attached: Any, resource: LakebaseAppResource
) -> str:
    """Resolve only the attached branch, matching PGHOST rather than list order."""
    branch = (attached.branch or "").strip()
    database = (attached.database or "").strip()
    database_path = _DATABASE_PATH.fullmatch(database)
    if database_path:
        database_branch = database_path.group(1)
        if branch and branch != database_branch:
            raise ValueError(
                "The Lakebase resource's database belongs to a different branch than its branch setting"
            )
        branch = database_branch
        # The resource's database ID need not be its PostgreSQL database name.
        metadata = await asyncio.to_thread(client.postgres.get_database, name=database)
        database = (
            getattr(metadata.status, "postgres_database", None)
            or getattr(metadata.spec, "postgres_database", None)
            or ""
        )
    if not database:
        raise ValueError(
            "The Lakebase Autoscaling resource does not identify a PostgreSQL database"
        )
    if database != resource.database:
        raise ValueError(
            "PGDATABASE does not match the attached Lakebase Autoscaling database. "
            "Remove manual PG overrides and redeploy with the intended database resource."
        )
    if not _BRANCH_PATH.fullmatch(branch):
        raise ValueError(
            "The Lakebase Autoscaling resource must identify its full projects/.../branches/... path"
        )

    # SDK pagination performs I/O during iteration, so consume it in the worker.
    endpoints = await asyncio.to_thread(
        lambda: list(client.postgres.list_endpoints(parent=branch))
    )
    matches = [
        endpoint
        for endpoint in endpoints
        if (getattr(getattr(endpoint.status, "hosts", None), "host", "") or "")
        .lower()
        .rstrip(".")
        == resource.host.lower().rstrip(".")
        and _ENDPOINT_PATH.fullmatch(endpoint.name or "")
        and endpoint.name.rsplit("/endpoints/", 1)[0] == branch
    ]
    if len(matches) != 1:
        raise ValueError(
            "Could not uniquely match PGHOST to an endpoint in the attached Lakebase branch. "
            "Check the database resource and remove manual PGHOST overrides before redeploying."
        )
    name: str = matches[0].name
    return name


async def resource_token(client: Any, resource: LakebaseAppResource) -> str:
    """Mint for the assigned endpoint or resolve the attached database's actual type."""
    endpoint = resource.endpoint.strip().lstrip("/")
    if _ENDPOINT_PATH.fullmatch(endpoint):
        credential = await asyncio.to_thread(
            client.postgres.generate_database_credential, endpoint=endpoint
        )
        token: str = credential.token
        return token

    # A hostname or absent valueFrom is not evidence of a Provisioned database.
    # Use the native resource metadata; its key is a label, not database identity.
    app = await asyncio.to_thread(
        client.apps.get, DatabricksAppInstallation.from_env().app_name
    )
    attached = _database_resource(app)
    if attached.postgres:
        endpoint = await _autoscaling_endpoint(client, attached.postgres, resource)
        credential = await asyncio.to_thread(
            client.postgres.generate_database_credential, endpoint=endpoint
        )
    else:
        if attached.database.database_name != resource.database:
            raise ValueError(
                "PGDATABASE does not match the attached Lakebase Provisioned database. "
                "Remove manual PG overrides and redeploy with the intended database resource."
            )
        if not attached.database.instance_name:
            raise ValueError(
                "The Lakebase Provisioned resource is missing its instance name"
            )
        credential = await asyncio.to_thread(
            client.database.generate_database_credential,
            request_id=str(uuid.uuid4()),
            instance_names=[attached.database.instance_name],
        )
    resolved: str = credential.token
    return resolved


def check_sqlite_fallback(required: bool) -> None:
    """Refuse, or warn about, a Databricks App starting without a Lakebase resource."""
    if required:
        raise RuntimeError("Attach a Lakebase database resource before deploying Kasal")
    logger.warning(
        "No Lakebase database resource is attached: Kasal is using the app "
        "container's SQLite file, which is not guaranteed to survive a restart or "
        "redeploy. "
        "Attach a Lakebase Database resource (key 'postgres') to keep data, or set "
        "KASAL_REQUIRE_LAKEBASE_RESOURCE=true in app.yaml to refuse to start without one."
    )


def resource_url(resource: LakebaseAppResource) -> str:
    return URL.create(
        "postgresql+asyncpg",
        username=resource.user,
        password="placeholder",
        host=resource.host,
        port=resource.port,
        database=resource.database,
    ).render_as_string(hide_password=False)


async def _created_engine(factory: "LakebaseSessionFactory") -> "AsyncEngine":
    """(Re)build the factory's engine and return it."""
    await factory.create_engine()
    if factory._engine is None:
        raise RuntimeError("Lakebase engine was not created")
    return factory._engine


async def initialize_resource_database() -> None:
    """Initialize only the assigned database, before any seeding or requests.

    The installation's tables go in the shared schema (``db/installation_schema.py``),
    as the apps' owner role when it exists, or in a schema of its own when
    sharing is off. On a first connection Kasal chooses the role and the schema,
    hands the role what this app still owns, and makes pgvector usable, acting as
    that role; all three are pinned for every later engine and child process,
    and the engine is rebuilt when they change what it was built with.
    """
    from sqlalchemy import text

    from src.core.databricks_app import (
        configured_database_schema,
        configured_owner_role,
        default_database_schema,
        own_database_schema,
        pin_database_role,
        pin_database_schema,
        pin_pgvector_schema,
    )
    from src.db.installation_schema import (
        choose_installation_schema,
        choose_owner_role,
        ensure_pgvector,
        hand_over_to,
        initialize_installation_tables,
        installation_search_path,
        set_role_statement,
    )
    from src.db.lakebase_session import LakebaseSessionFactory
    from src.db.lakebase_state import mark_lakebase_activated
    from src.db.session import async_session_factory

    resource = LakebaseAppResource.from_env()
    if resource is None:
        raise ValueError("Attach a Lakebase database resource before deploying Kasal")
    factory = LakebaseSessionFactory(resource.endpoint or resource.host)
    try:
        built_with = installation_search_path()
        engine = await _created_engine(factory)
        async with engine.begin() as probe:
            role = await choose_owner_role(probe, configured_owner_role())
            if role:
                await hand_over_to(probe, role)
                # This transaction only (SET in a transaction ends with it); the
                # rebuilt engine below acts as the role on every connection.
                await probe.execute(text(set_role_statement(role)))
            schema = await choose_installation_schema(
                probe,
                configured=configured_database_schema(),
                default=default_database_schema(),
                shared=role is not None,
                own=own_database_schema(),
            )
            pgvector = await ensure_pgvector(probe)
            if role:
                await probe.execute(text("RESET ROLE"))
        if role:
            pin_database_role(role)
        pin_database_schema(schema)
        pin_pgvector_schema(pgvector)
        if role or installation_search_path() != built_with:
            engine = await _created_engine(factory)  # the engine follows the pins
        logger.info(
            "This installation's tables are in schema %s (search path %s)%s",
            schema,
            installation_search_path(),
            f", shared by the apps acting as role {role}" if role else "",
        )
        async with engine.begin() as connection:
            await initialize_installation_tables(connection, schema)
        # Persist keys with the app identity before any seeder or request can
        # write credentials. The transaction serializes competing startups.
        from src.utils.databricks_app_keys import initialize_app_keys

        async with engine.begin() as connection:
            await initialize_app_keys(connection)
        session_factory = factory._session_factory
        if session_factory is None:
            raise RuntimeError("Lakebase engine was created without a session factory")
        async_session_factory.activate_lakebase(session_factory)
        mark_lakebase_activated()
        # Keep the engine and refresh task in the factory used by normal reads.
        from src.db import lakebase_session

        lakebase_session._lakebase_factory = factory
    except Exception:
        await factory.dispose()
        raise
