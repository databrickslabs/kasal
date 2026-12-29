"""Bringing the database up at startup, and the first steps that need it."""

import logging

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.services.execution.cleanup import ExecutionCleanupService
from src.utils.databricks_app import (
    LakebaseAppResource,
    is_databricks_app,
    lakebase_resource_required,
)


async def initialize_database(system_logger: logging.Logger) -> bool:
    """Create the file and the tables; returns whether this is an installed Lakebase.

    A failure is fatal on an installed database, or inside Apps when
    KASAL_REQUIRE_LAKEBASE_RESOURCE is "true"; elsewhere the app starts without it.
    """
    from src.db.session import init_db, set_main_event_loop
    from src.models.all_models import Base

    # Capture the main event loop for smart engine selection
    set_main_event_loop()

    # Initialize database first - this creates both the file and tables
    system_logger.info("Initializing database during lifespan...")
    installed_database = LakebaseAppResource.from_env() is not None
    try:
        await init_db(Base.metadata)
        if installed_database:
            from src.services.memory.config.lakebase_service import (
                LakebaseMemoryService,
            )

            memory_setup = await LakebaseMemoryService().initialize_tables()
            if not memory_setup.get("success"):
                raise RuntimeError(
                    memory_setup.get("message")
                    or "Lakebase memory initialization failed"
                )
        system_logger.info("Database initialization complete")
    except Exception as e:
        system_logger.exception("Database initialization failed: %s", e)
        if installed_database or (is_databricks_app() and lakebase_resource_required()):
            raise
    return installed_database


async def on_database_ready(system_logger: logging.Logger) -> None:
    """Startup steps that need the database. Neither may stop the app starting."""
    # Configuration → Engines settings for synchronous readers (Jev URL, run
    # budgets, agent time limit). Never raises: defaults apply on failure.
    from src.services.settings import engine_settings_loader

    await engine_settings_loader.load()

    system_logger.info("Cleaning up stale jobs from previous run...")
    # Never raises either: a failed cleanup is logged there and reports 0.
    cleaned_jobs = await ExecutionCleanupService.cleanup_stale_jobs_on_startup()
    if cleaned_jobs > 0:
        system_logger.info("Successfully cleaned up %s stale jobs", cleaned_jobs)


async def heal_activated_lakebase(
    session_factory: async_sessionmaker[AsyncSession], system_logger: logging.Logger
) -> None:
    """Self-heal the ACTIVE Lakebase schema. Best-effort.

    init_db() already ran the same pass, but against the local/default engine
    BEFORE the hot-swap — so it never touched the Lakebase. Re-running it here
    (create-missing-tables + add-missing-columns, all idempotent and
    NON-DESTRUCTIVE) is the only path that heals a customer's PRE-EXISTING
    Lakebase, e.g. adding powerbi_extraction without the destructive DROP SCHEMA
    the migrate UI would do. "complete" is logged only when every step applied.

    Each heal step runs in its own savepoint and is recorded as a gap when it
    fails, so what reaches here is the connection or the commit failing.
    """
    try:
        from src.services.databricks.lakebase.schema_health import heal_schema

        async with session_factory() as heal_session:
            gaps = await heal_schema(await heal_session.connection())
            await heal_session.commit()
    except (SQLAlchemyError, OSError) as heal_err:
        system_logger.warning("Lakebase schema self-heal skipped: %s", heal_err)
        return
    if gaps:
        system_logger.warning(
            "Lakebase schema self-heal incomplete: %d step(s) did not apply "
            "(see the ERROR above; /health/db lists them)",
            len(gaps),
        )
    else:
        system_logger.info("Lakebase schema self-heal complete")
