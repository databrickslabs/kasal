"""Startup for a Databricks App with a Lakebase resource bound.

Builds the installation's tables, keys and pins, then hands the engine to the
session layer. It sits above ``app_resource`` and ``lakebase_session`` (it uses
both), so neither of those imports it back.
"""

import logging
from typing import TYPE_CHECKING

from src.utils.databricks_app import LakebaseAppResource

if TYPE_CHECKING:
    from sqlalchemy import MetaData
    from sqlalchemy.ext.asyncio import AsyncEngine

    from src.db.lakebase_session import LakebaseSessionFactory

logger = logging.getLogger(__name__)


async def _created_engine(factory: "LakebaseSessionFactory") -> "AsyncEngine":
    """(Re)build the factory's engine and return it."""
    await factory.create_engine()
    if factory._engine is None:
        raise RuntimeError("Lakebase engine was not created")
    return factory._engine


async def initialize_resource_database(metadata: "MetaData") -> None:
    """Initialize only the assigned database, before any seeding or requests.

    The installation's tables go in the shared schema (``db/installation_schema.py``),
    as the apps' owner role when it exists, or in a schema of its own when
    sharing is off. On a first connection Kasal chooses the role and the schema,
    hands the role what this app still owns, and makes pgvector usable, acting as
    that role; all three are pinned for every later engine and child process,
    and the engine is rebuilt when they change what it was built with.
    ``metadata`` is the models' ``Base.metadata`` (``db`` does not import them).
    """
    from sqlalchemy import text

    from src.db.engine_state import async_session_factory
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
    from src.utils.databricks_app import (
        configured_database_schema,
        configured_owner_role,
        default_database_schema,
        own_database_schema,
        pin_database_role,
        pin_database_schema,
        pin_pgvector_schema,
    )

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
            await initialize_installation_tables(connection, schema, metadata)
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
