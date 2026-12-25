"""The session layer: which database a caller gets, and the transaction around it.

Routing (``routed_scoped_session``, ``get_isolated_db_session``), schema setup
(``init_db``) and teardown live here. The engines, the swappable
``async_session_factory`` and the request-session ContextVars live in
``engine_state`` and are re-exported below for existing importers.
"""

import asyncio
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, AsyncIterator, Dict, Optional

from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from src.config.settings import settings
from src.core.logger import LoggerManager
from src.db import engine_state, sqlite_loop_ownership

# Re-exported with explicit aliases: these moved to engine_state, and existing
# importers keep using them from session (same objects, no copies).
from src.db.engine_state import SQL_DEBUG as SQL_DEBUG
from src.db.engine_state import _enter_request_session as _enter_request_session
from src.db.engine_state import _exit_request_session as _exit_request_session
from src.db.engine_state import (
    _get_isolated_sqlite_session_factory as _get_isolated_sqlite_session_factory,
)
from src.db.engine_state import _local_session_factory as _local_session_factory
from src.db.engine_state import _request_session as _request_session
from src.db.engine_state import _request_session_owner as _request_session_owner
from src.db.engine_state import _SwappableSessionFactory as _SwappableSessionFactory
from src.db.engine_state import async_session_factory as async_session_factory
from src.db.engine_state import configure_sqlite as configure_sqlite
from src.db.engine_state import connect_args as connect_args
from src.db.engine_state import engine as engine
from src.db.engine_state import (
    foreign_loop_session_factory as foreign_loop_session_factory,
)
from src.db.engine_state import get_isolation_level as get_isolation_level
from src.db.engine_state import get_sqlite_connect_args as get_sqlite_connect_args
from src.db.engine_state import get_sqlite_poolclass as get_sqlite_poolclass
from src.db.engine_state import isolation_level as isolation_level
from src.db.engine_state import nullpool_engine as nullpool_engine
from src.db.engine_state import pooled_engine as pooled_engine
from src.db.engine_state import sync_session_factory as sync_session_factory
from src.db.engine_state import use_nullpool as use_nullpool
from src.db.self_heal import (
    run_schema_self_heal as run_schema_self_heal,  # re-exported: main.py + Lakebase import it from here
)
from src.utils.sql_identifiers import quote_identifier
from src.utils.sql_identifiers import validate_identifier as _validate_identifier

logger = logging.getLogger(__name__)

#: In public, not the session's first schema (see db/installation_schema.py).
_CREATE_PGVECTOR = "CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public"


def _create_database_sql(db_name: str) -> str:
    """CREATE DATABASE for an already-validated name: a database name cannot be
    a bound parameter, so it is quoted into the statement."""
    return f"CREATE DATABASE {quote_identifier(db_name)}"


logger_manager = LoggerManager.get_instance()


class SQLAlchemyLogger:
    def __init__(self) -> None:
        self.formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        self.log_dir = logger_manager.log_dir
        self.setup_logger()

    def setup_logger(self) -> None:
        # Create sqlalchemy.log file handler
        sqlalchemy_log_file = self.log_dir / "sqlalchemy.log"

        # Get the sqlalchemy engine logger
        engine_logger = logging.getLogger("sqlalchemy.engine")

        # When SQL_DEBUG is enabled, we want both console and file output
        if SQL_DEBUG:
            engine_logger.setLevel(logging.INFO)
            # Clear existing handlers to avoid duplicates
            engine_logger.handlers = []
            engine_logger.propagate = False

            # Add console handler for immediate visibility
            console_handler = logging.StreamHandler()
            console_handler.setFormatter(logging.Formatter("[SQL] %(message)s"))
            engine_logger.addHandler(console_handler)

            # Also add file handler for persistent logging
            file_handler = logging.handlers.RotatingFileHandler(
                sqlalchemy_log_file,
                maxBytes=10 * 1024 * 1024,  # 10MB
                backupCount=5,
                encoding="utf-8",
            )
            file_handler.setFormatter(self.formatter)
            engine_logger.addHandler(file_handler)
        else:
            # In non-debug mode, respect centralized configuration
            # but ensure file handler exists
            engine_logger.propagate = False

        # Ensure handlers are set up properly
        if not engine_logger.handlers:
            # Create file handler if not already configured elsewhere
            file_handler = logging.handlers.RotatingFileHandler(
                sqlalchemy_log_file,
                maxBytes=10 * 1024 * 1024,  # 10MB
                backupCount=5,
                encoding="utf-8",
            )
            file_handler.setFormatter(self.formatter)
            engine_logger.addHandler(file_handler)

        # Log that the database logger has been configured
        logger.info(f"SQLAlchemy logs will be written to {sqlalchemy_log_file}")
        if SQL_DEBUG:
            logger.info("SQL_DEBUG enabled: SQL queries will also be shown in console")


# Initialize SQLAlchemy logging
sql_logger = SQLAlchemyLogger()

main_event_loop: Optional[asyncio.AbstractEventLoop] = None


def set_main_event_loop() -> None:
    """
    Capture the main event loop when the FastAPI app starts.
    This should be called from the lifespan/startup event.
    """
    global main_event_loop
    try:
        main_event_loop = asyncio.get_running_loop()
        logger.info(f"Main event loop captured: {id(main_event_loop)}")
    except RuntimeError:
        logger.warning("Failed to capture main event loop")
        return
    # The server's loop owns the shared SQLite connection (see
    # sqlite_loop_ownership). Registered here, not at import: no loop exists then.
    sqlite_loop_ownership.register_db_owner_loop(main_event_loop)


# Try to detect early if we're in an async context
try:
    main_event_loop = asyncio.get_running_loop()
    logger.info(f"Main event loop detected during import: {id(main_event_loop)}")
except RuntimeError:
    # No event loop running yet - will be set later by set_main_event_loop()
    logger.info("No event loop during module import - will capture during app startup")


def _usable_for_more_sql(session: AsyncSession) -> bool:
    """Whether ``session`` can still take a query, i.e. is not mid-commit.

    Reusing the request session is the whole point of branch 1, but a session
    COMMITTING is briefly in ``PREPARED`` state, and SQLAlchemy refuses further SQL
    on it: "This session is in 'prepared' state; no further SQL can be emitted
    within this transaction."

    That is reachable because ``commit()`` -> ``_prepare_impl()`` -> ``flush()``, and
    a flush can run application code that reads the database again — the light-agent
    path did exactly this, committing a terminal run status and then building its
    embedder config, whose API-key lookup landed back on the same session. The read
    failed, the Databricks key read as absent, embeddings fell back to a local Ollama
    that was not running, and memory silently saved with no vector.

    Falling through to a NEW session is correct here: a nested read that cannot join
    the in-flight transaction is better served by its own, and it sees the committed
    state either way.
    """
    from sqlalchemy.orm.session import SessionTransactionState

    try:
        transaction = session.sync_session._transaction
    except Exception:  # noqa: BLE001 - a test double, or no sync_session
        return True
    if transaction is None:
        return True
    state = getattr(transaction, "_state", None)
    # Only REFUSE on a state we positively recognise as unusable. A MagicMock's
    # attribute access yields another Mock, so an `is ACTIVE` test would reject every
    # test double and every future SQLAlchemy state name.
    return state not in (
        SessionTransactionState.PREPARED,
        SessionTransactionState.COMMITTED,
        SessionTransactionState.CLOSED,
        SessionTransactionState.DEACTIVE,
    )


@asynccontextmanager
async def routed_scoped_session() -> AsyncIterator[AsyncSession]:
    """The one way to get a session outside an HTTP request.

    Three branches, in order:

    1. **Inside a request** — yield THAT session, so the caller joins the single
       request transaction rather than opening a competing one.
    2. **Already resolving auth** — use the raw factory. This is the recursion
       break; see below.
    3. **Otherwise** — go through the database ROUTER, which re-reads
       ``is_lakebase_enabled()`` on every call.

    Branch 3 is the point. ``async_session_factory`` is a per-process SNAPSHOT that
    only a SUBPROCESS ever swaps to Lakebase (``activate_lakebase_in_subprocess``);
    the main process never does. So anything running IN-PROCESS outside a request —
    a FastAPI ``BackgroundTask``, which is where the whole Chat path runs — read
    local SQLite while the crew and flow subprocesses read Lakebase. Same config,
    opposite answers, no error: an MCP server enabled for the workspace produced
    "Added 1 explicit MCP servers" in Agent Builder and "Added 0" in Chat.

    Branch 2 is why this helper cannot simply always route. The router needs a
    credential to reach Lakebase and resolves one via ``get_auth_context`` →
    ``ApiKeysService`` — itself a caller of this function. Routing that read closes
    the loop, which the deployed app logged 1,287 times as "maximum recursion depth
    exceeded", killing every crew and flow subprocess. ``_RESOLVING_AUTH`` is set
    for the duration of an auth resolution (by ``get_auth_context`` on its
    outermost entry, and by the router before it calls auth), and it is a
    ContextVar rather than a bool so one task's lookup cannot disable routing for
    another's. The bootstrap read wants the local database anyway: the Lakebase
    config row lives there by design.

    This replaced ``request_scoped_session``, which had branch 1 and then went
    straight to the snapshot — unconditionally, whether or not auth was involved.
    That looked safe (the name says "request-scoped") and was the same silent split
    as the raw factory in 33 of its 37 call sites.

    Branches 2 and 3 OWN their session: a clean exit commits, an exception rolls
    back, and both happen in the caller's task before the block returns. Branch 1
    does neither, because the transaction belongs to the request.
    """
    existing = _request_session.get(None)
    # Reuse the request session ONLY for code running in the task that owns it.
    # A task spawned mid-request (asyncio.create_task) inherits a COPY of these
    # vars but has a different current_task(), so it falls through to the router
    # and gets a fresh connection instead of colliding on the request's — which
    # is closed/concurrently-busy by the time the child runs. This is what makes
    # the primitive safe without every spawn site remembering to detach.
    if (
        existing is not None
        and _request_session_owner.get(None) is asyncio.current_task()
        and _usable_for_more_sql(existing)
    ):
        yield existing
        return

    # Imported here, not at module scope: both modules import THIS one.
    from src.utils.databricks_auth import _RESOLVING_AUTH

    if _RESOLVING_AUTH.get():
        async with async_session_factory() as session:
            try:
                yield session
            except Exception:
                await session.rollback()
                raise
            await session.commit()
        return

    from src.db.database_router import get_smart_db_session

    # Drive the router as a context manager, NOT `async for ...: yield; break`.
    # The break left the router suspended at its yield, so its commit never ran
    # and its rollback, close and _request_session reset happened later, in a
    # finaliser task. The reset then failed (wrong Context), and the next block
    # in this task reused the finished session through branch 1.
    async with asynccontextmanager(get_smart_db_session)() as session:
        yield session


# NOTE: detach_request_session() / background_task_context() were removed once
# routed_scoped_session became ownership-aware. They existed only to clear
# `_request_session` in a spawned task so it wouldn't reuse the request's
# session; the ownership check (reuse only when current_task() owns the session)
# now does that automatically for every create_task child. There is one way to
# get a session outside a request — routed_scoped_session — and nothing to
# remember at the spawn site. A task that genuinely needs its own private
# connection uses get_isolated_db_session().


# (was: ``safe_async_session`` — a third session helper, now DELETED.)
# It wrapped the raw ``async_session_factory`` and swallowed errors from
# ``session.close()``, for crew/flow subprocess work where a SQLite connection
# went stale after the greenlet context was lost. It had no caller left in
# ``src/`` — only its own tests, plus eleven ``patch("src.db.session.
# safe_async_session", ...)`` in the flow-executor tests that were patching a
# name the code under test no longer touched, i.e. asserting nothing. That is
# the same failure mode ``request_scoped_session`` had: a helper that reads as
# the careful option, keeps a per-process SNAPSHOT of the factory underneath,
# and stays alive because its tests still pass. Two helpers remain by design —
# ``routed_scoped_session`` (the default) and ``get_isolated_db_session``
# (connection isolation on SQLite). Do not add a third.


@asynccontextmanager
async def get_isolated_db_session() -> AsyncIterator[AsyncSession]:
    """Yield a session whose connection is NOT shared with any other session.

    Use for a multi-step unit of work that interleaves DB writes with long
    awaits (e.g. progressive crew generation: commit an agent, then make a
    seconds-long LLM call, then insert a task referencing it). On the shared
    SQLite connection a concurrent session's commit/rollback in that window can
    silently discard the committed agent and break the task's foreign key; a
    private connection removes that hazard. For SQLite this uses a dedicated
    NullPool engine (private connection); for PostgreSQL/Lakebase, where each
    pooled checkout is already private, it falls through to the normal (possibly
    Lakebase-swapped) factory.
    """
    if (
        str(settings.DATABASE_URI).startswith("sqlite")
        and not async_session_factory.is_lakebase
    ):
        # The global Lakebase swap (main.py lifespan / activate_lakebase_in_subprocess)
        # is PER-PROCESS and can fail or lag, leaving THIS process's
        # async_session_factory on local SQLite even though Lakebase is enabled in
        # the DB config. Reads route to Lakebase off is_lakebase_enabled() via
        # get_smart_db_session — INDEPENDENT of the swap state. So if we wrote to the
        # private SQLite engine here while Lakebase is enabled, the row would land in
        # local SQLite while every read looks in Lakebase, i.e. "Execution not found"
        # 404 storms (e751d923 moved create_execution's parent-row write onto this
        # helper and regressed exactly that). Follow the SAME signal as reads: when
        # Lakebase is enabled, write through the same Lakebase factory the reads use.
        from src.db.database_router import (
            get_lakebase_config_from_db,
            is_lakebase_enabled,
        )

        if await is_lakebase_enabled():
            from src.db.lakebase_session import get_lakebase_session

            config = await get_lakebase_config_from_db()
            instance_name = (config or {}).get("instance_name")
            async with get_lakebase_session(instance_name) as session:
                yield session
            return
        factory = _get_isolated_sqlite_session_factory()
        async with factory() as session:
            yield session
    else:
        # PostgreSQL or a Lakebase-swapped factory: pooled connections are
        # already per-checkout, so there is no shared-connection hazard.
        async with async_session_factory() as session:
            yield session


def _ensure_sqlite_file(sqlite_db_path: str) -> None:
    """Create the SQLite file, and its folder, when missing. Blocking file I/O:
    init_db runs it in a worker thread."""
    db_path = sqlite_db_path
    # Get absolute path if relative
    if not os.path.isabs(db_path):
        db_path = os.path.abspath(db_path)

    logger.info("Database path: %s", db_path)

    # Create directory if it doesn't exist
    db_dir = os.path.dirname(db_path)
    if db_dir and not os.path.exists(db_dir):
        logger.info("Creating database directory: %s", db_dir)
        os.makedirs(db_dir, exist_ok=True)

    # Create empty database file if it doesn't exist, and initialize it as SQLite
    if not os.path.exists(db_path):
        logger.info("Creating new SQLite database file: %s", db_path)
        with open(db_path, "w"):
            pass
        sqlite3.connect(db_path).close()
        logger.info("Empty database file created at %s", db_path)


def _sqlite_table_names(sqlite_db_path: str) -> Optional[list[str]]:
    """Names of the tables in the SQLite file, or None when it is missing or empty.
    Blocking: init_db runs it in a worker thread."""
    db_path = os.path.abspath(sqlite_db_path)
    if not os.path.exists(db_path) or os.path.getsize(db_path) == 0:
        return None
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
        return [row[0] for row in cursor.fetchall()]
    finally:
        conn.close()


# Database initialization
async def init_db(metadata: MetaData) -> None:
    """Initialize database tables if they don't exist.

    ``metadata`` is the models' ``Base.metadata``: the caller imports the models,
    because ``db`` sits below them and must not.
    """
    from src.utils.databricks_app import LakebaseAppResource, is_databricks_app

    if LakebaseAppResource.from_env() is not None:
        from src.db.lakebase_bootstrap import initialize_resource_database

        await initialize_resource_database(metadata)
        return
    if is_databricks_app():
        from src.db.app_resource import check_sqlite_fallback

        check_sqlite_fallback(os.getenv("KASAL_REQUIRE_LAKEBASE_RESOURCE") == "true")
    try:
        sqlite_db_path: str = settings.SQLITE_DB_PATH or ""  # has a default
        # For PostgreSQL, check if database exists and create if not
        if str(settings.DATABASE_URI).startswith("postgresql"):
            await _ensure_postgres_database()

        # For SQLite, ensure database file exists (blocking file I/O: off the loop)
        if str(settings.DATABASE_URI).startswith("sqlite"):
            await asyncio.to_thread(_ensure_sqlite_file, sqlite_db_path)

        # Create all tables in a completely separate, isolated transaction
        logger.info("Creating database tables...")

        # Only create tables if they don't already exist
        if not await _sqlite_tables_exist(sqlite_db_path):
            await _create_tables(metadata)

        await _self_heal_schema(metadata)

        # Verify tables were created for SQLite
        if str(settings.DATABASE_URI).startswith("sqlite"):
            await _verify_sqlite_tables(sqlite_db_path)
    except Exception as e:
        logger.error(f"Error initializing database: {str(e)}")
        # Print full traceback for debugging
        import traceback

        logger.error(traceback.format_exc())
        raise


async def _ensure_postgres_database() -> None:
    """Create the configured PostgreSQL database when it does not exist yet."""
    import asyncpg

    # Extract connection parameters
    db_name = settings.POSTGRES_DB
    server: Dict[str, object] = {
        "host": settings.POSTGRES_SERVER,
        "port": settings.POSTGRES_PORT,
        "user": settings.POSTGRES_USER,
        "password": settings.POSTGRES_PASSWORD,
    }

    # Defense-in-depth: validate db_name even though it comes from
    # environment settings, to prevent SQL injection via CREATE DATABASE.
    _validate_identifier(db_name, "database name")

    try:
        # First, try to connect to the specified database
        test_conn = await asyncpg.connect(**server, database=db_name)
        await test_conn.close()
        logger.info(f"Database '{db_name}' exists and is accessible")
    except asyncpg.InvalidCatalogNameError:
        # Database doesn't exist, create it
        logger.info(f"Database '{db_name}' does not exist. Creating it...")
        await _create_postgres_database(server, db_name)


async def _create_postgres_database(server: Dict[str, object], db_name: str) -> None:
    """CREATE DATABASE ``db_name`` through the server's default database."""
    import asyncpg

    # Connect to postgres database to create the new database
    admin_conn = await asyncpg.connect(
        **server,
        database="postgres",  # Connect to default postgres database
    )

    try:
        # Create the database
        await admin_conn.execute(_create_database_sql(db_name))
        logger.info(f"Database '{db_name}' created successfully")
    except asyncpg.DuplicateDatabaseError:
        logger.info(f"Database '{db_name}' already exists")
    except Exception as e:
        logger.error(f"Error creating database: {e}")
        raise
    finally:
        await admin_conn.close()


async def _sqlite_tables_exist(sqlite_db_path: str) -> bool:
    """For SQLite, whether the tables already exist (never true elsewhere)."""
    tables_exist = False
    if str(settings.DATABASE_URI).startswith("sqlite"):
        try:
            tables = await asyncio.to_thread(_sqlite_table_names, sqlite_db_path)

            # SQLite has a sqlite_master table by default
            if tables and len(tables) > 1:
                logger.info("Tables already exist: %s", ", ".join(tables))
                tables_exist = True
        except Exception as e:
            logger.error(f"Error checking existing tables: {e}")
    return tables_exist


async def _create_tables(metadata: MetaData) -> None:
    """Create every table on a fresh engine optimized for table creation."""
    # Use a fresh engine for initialization with settings optimized for table creation
    init_engine_opts: Dict[str, Any] = {
        "echo": SQL_DEBUG,  # Control SQL logging via SQL_DEBUG env var
        "future": True,
    }

    # For SQLite, don't set isolation_level to avoid errors
    if not str(settings.DATABASE_URI).startswith("sqlite"):
        init_engine_opts["isolation_level"] = (
            "AUTOCOMMIT"  # Use AUTOCOMMIT for table creation
        )
        init_engine_opts["poolclass"] = (
            NullPool  # Avoid pooling during init to isolate loop
        )

    # Create a dedicated engine just for initialization
    engine_for_init = create_async_engine(
        str(settings.DATABASE_URI), **init_engine_opts
    )

    async with engine_for_init.connect() as conn:
        logger.info("Database connection established")

    # Ensure pgvector extension (PostgreSQL) before table creation
    if not str(settings.DATABASE_URI).startswith("sqlite"):
        await _ensure_pgvector(engine_for_init)

    # Then create tables
    try:
        async with engine_for_init.begin() as conn:
            await conn.run_sync(metadata.create_all)
            logger.info("Tables created successfully")
    except Exception as table_error:
        logger.error(f"Error creating tables: {table_error}")
        import traceback

        logger.error(traceback.format_exc())
        raise

    await engine_for_init.dispose()

    logger.info("Database tables initialized successfully")


async def _ensure_pgvector(engine_for_init: AsyncEngine) -> None:
    """Install the pgvector extension when missing; warn when it cannot be."""
    try:
        logger.info("Checking pgvector extension...")
        async with engine_for_init.connect() as conn:
            result = await conn.execute(
                text("SELECT 1 FROM pg_extension WHERE extname = 'vector'")
            )
            extension_exists = result.fetchone() is not None
            if not extension_exists:
                logger.info("Installing pgvector extension...")
                await conn.execute(text(_CREATE_PGVECTOR))
                await conn.commit()
                logger.info("pgvector extension installed successfully")
            else:
                logger.info("pgvector extension already installed")
    except Exception as e:
        logger.warning(f"Could not install pgvector extension: {e}")
        logger.warning(
            "The database will work but documentation embeddings table will not be created"
        )


async def _self_heal_schema(metadata: MetaData) -> None:
    """Self-heal: create missing tables and add missing columns.

    Runs even when the tables already existed (create_all is skipped then). DBs
    created before these tables/columns were added would otherwise be missing
    them.
    """
    try:
        ensure_engine = create_async_engine(
            str(settings.DATABASE_URI), future=True, echo=SQL_DEBUG
        )
        try:
            async with ensure_engine.begin() as conn:
                await run_schema_self_heal(conn, metadata=metadata)
        finally:
            await ensure_engine.dispose()
    except Exception as ensure_err:
        logger.warning(f"column ensure skipped: {ensure_err}")


async def _verify_sqlite_tables(sqlite_db_path: str) -> None:
    """Log the tables the SQLite file holds after initialization."""
    try:
        logger.info("Verifying tables in: %s", sqlite_db_path)
        tables = await asyncio.to_thread(_sqlite_table_names, sqlite_db_path)

        if tables is not None:
            table_count = len(tables)
            logger.info(
                "Verified %s tables in database: %s",
                table_count,
                ", ".join(tables),
            )
            if table_count == 0:
                logger.error("No tables were created in the database!")
        else:
            logger.error(
                "Database file not found or empty after initialization: %s",
                sqlite_db_path,
            )
    except Exception as e:
        logger.error(f"Error verifying tables: {e}")
        import traceback

        logger.error(traceback.format_exc())


async def get_local_db() -> AsyncGenerator[AsyncSession, None]:
    """Yield a session connected to the LOCAL database (SQLite/PG),
    bypassing the Lakebase swap.  Used for bootstrap config tables
    like database_configs that are never migrated to Lakebase.

    Routes take it through ``LocalSessionDep``, which commits before the
    response is sent; this request-scoped teardown runs after it."""
    private = foreign_loop_session_factory()
    factory = private if private is not None else _local_session_factory
    async with factory() as session:
        tokens = _enter_request_session(session)
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            _exit_request_session(tokens)
            await session.close()


# get_db (the old request dependency) and get_sync_db are gone: inside a
# request use SessionDep, outside one routed_scoped_session().


# Graceful engine disposal to avoid event-loop mismatch on shutdown
async def dispose_engines() -> None:
    """
    Dispose all async engines/pools while the FastAPI event loop is still alive.
    This prevents asyncpg from attempting to close connections on a different
    loop during interpreter shutdown ("Future attached to a different loop").

    Also disposes the global Lakebase session factory to ensure a clean
    switch between database backends (SQLite/PG <-> Lakebase).
    """
    try:
        # The pooled, nullpool and isolated SQLite engines are optional names.
        candidates = [
            engine,
            globals().get("pooled_engine"),
            globals().get("nullpool_engine"),
            engine_state._isolated_sqlite_engine,
        ]
        engines = [eng for eng in candidates if eng is not None]

        # De-duplicate in case some references are the same (e.g., SQLite)
        seen = set()
        unique_engines = []
        for eng in engines:
            if eng is not None and id(eng) not in seen:
                seen.add(id(eng))
                unique_engines.append(eng)

        for eng in unique_engines:
            try:
                logger.info(f"Disposing SQLAlchemy engine {eng}...")
                await eng.dispose()
            except Exception as e:
                logger.warning(f"Error disposing engine {eng}: {e}")

        # Also dispose the Lakebase factory to force fresh connections
        # on the next request after a backend switch
        try:
            from src.db.lakebase_session import dispose_lakebase_factory

            await dispose_lakebase_factory()
        except Exception as e:
            logger.warning(f"Error disposing Lakebase factory: {e}")
    except Exception as outer_e:
        logger.warning(f"dispose_engines encountered an error: {outer_e}")
