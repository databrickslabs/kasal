"""Engine and session-factory state: the one place the process's engines are built.

``session.py`` (the routing layer) and ``database_router.py`` both read these
names, and neither is imported from here, so the dependency points one way:
router -> engine_state. This module imports no other ``db`` module. Where a name
is swapped at runtime (the Lakebase hot-swap on ``async_session_factory``), the
object is mutated in place, never rebound, so every importer sees the current
state.
"""

import asyncio
import contextlib
import logging
import os
from contextvars import ContextVar, Token
from typing import Callable, Dict, Optional, Protocol, Tuple

from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.config.settings import settings
from src.core.logger import LoggerManager
from src.db import sqlite_loop_ownership

# Configure logging using LoggerManager
logger_manager = LoggerManager.get_instance()
if not logger_manager._initialized or not logger_manager._log_dir:
    # Initialize with environment variable if available
    log_dir = os.environ.get("LOG_DIR")
    if log_dir:
        logger_manager.initialize(log_dir)
    else:
        logger_manager.initialize()

# Get module logger
logger = logging.getLogger(__name__)

# Check if SQL debugging is enabled via environment variable or debug all
SQL_DEBUG = (
    os.environ.get("SQL_DEBUG", "false").lower() == "true"
    or os.environ.get("KASAL_DEBUG_ALL", "false").lower() == "true"
    or os.environ.get("KASAL_LOG_DATABASE", "").upper() == "DEBUG"
)
if SQL_DEBUG:
    logger.warning("=" * 80)
    logger.warning("SQL_DEBUG is ENABLED - All SQL queries will be logged!")
    logger.warning("This WILL impact performance. Disable when done debugging.")
    logger.warning("To disable: unset SQL_DEBUG or export SQL_DEBUG=false")
    logger.warning("=" * 80)


# Database retry decorator for handling SQLite locks


from sqlalchemy.pool import (  # noqa: E402 - import follows module initialization
    AsyncAdaptedQueuePool,
    NullPool,
    StaticPool,
)

# Determine if we should use NullPool for event loop isolation
# This is necessary when running in environments with multiple event loops
# such as with CrewAI memory backends or during testing
use_nullpool = os.environ.get("USE_NULLPOOL", "false").lower() == "true"


# Determine isolation level based on database type
def get_isolation_level(database_uri: str) -> Optional[str]:
    """Get appropriate isolation level based on database type."""
    if database_uri.startswith("sqlite"):
        # SQLite with SQLAlchemy: Use None for autocommit behavior with async
        # This allows SQLite to handle transactions automatically
        return None
    else:
        # PostgreSQL supports: READ COMMITTED, READ UNCOMMITTED, REPEATABLE READ, SERIALIZABLE
        return "READ COMMITTED"


def get_sqlite_connect_args(database_uri: str) -> Dict[str, object]:
    """Get SQLite-specific connection arguments for better concurrent access."""
    if database_uri.startswith("sqlite"):
        return {
            "check_same_thread": False,  # Allow SQLite to be used across threads
            "timeout": 60,  # Increase to 60 seconds for heavy operations
            # Note: isolation_level is set at engine level, not in connect_args for SQLite
        }
    return {}


def get_sqlite_poolclass() -> type[StaticPool]:
    """Pool class for the SQLite engine: StaticPool.

    NullPool opens a FRESH aiosqlite connection per checkout, so every
    concurrent writer (API loop, trace/logs writer, OTel exporter thread,
    flow/crew subprocess) gets its own connection. On SQLite — a single-writer
    database — those connections contend for the one write lock and, once write
    load grows (memory/chat-session writes, multi-crew HITL flow resumes),
    callers exceed busy_timeout and fail with "database is locked".

    StaticPool shares ONE connection so writes serialize through it, which
    eliminates that contention. WAL mode + busy_timeout (configure_sqlite) plus
    check_same_thread=False keep the shared connection safe across threads. This
    reverts the StaticPool->NullPool switch from 205b5f57; that switch was made
    to avoid MissingGreenlet / "Cannot operate on a closed database" at
    cross-loop teardown, so watch for those if connection lifetimes change.
    """
    return StaticPool


isolation_level = get_isolation_level(str(settings.DATABASE_URI))
connect_args = get_sqlite_connect_args(str(settings.DATABASE_URI))

# Create intelligent dual-engine setup for optimal performance
# Strategy: Use pooled connections for main app, NullPool for background tasks

if str(settings.DATABASE_URI).startswith("sqlite"):
    # SQLite: StaticPool — ONE shared aiosqlite connection so concurrent writers
    # serialize through it instead of each opening its own connection and
    # contending for SQLite's single write lock ("database is locked"). WAL mode
    # + busy_timeout (configure_sqlite, applied via the "connect" event) and
    # check_same_thread=False keep the shared connection safe across threads.
    # See get_sqlite_poolclass() for the NullPool trade-off (205b5f57).
    logger.info(
        "SQLite detected - using StaticPool (single shared connection) to "
        "serialize writes and avoid 'database is locked'"
    )
    engine = create_async_engine(
        str(settings.DATABASE_URI),
        echo=SQL_DEBUG,
        future=True,
        poolclass=get_sqlite_poolclass(),
        connect_args={
            **connect_args,
            "check_same_thread": False,
        },
    )
    # For SQLite, both engines are the same
    pooled_engine = engine
    nullpool_engine = engine

else:
    # PostgreSQL: Create TWO engines for different contexts
    logger.info("=" * 80)
    logger.info(
        "PostgreSQL detected - creating dual-engine setup for optimal performance"
    )
    logger.info(
        "Main app will use pooled connections, background tasks will use NullPool"
    )
    logger.info("=" * 80)

    # 1. Create POOLED engine for main FastAPI application (best performance)
    pooled_engine_opts = {
        "echo": SQL_DEBUG,
        "future": True,
        "poolclass": AsyncAdaptedQueuePool,
        "pool_size": 20,  # Keep 20 connections ready for web requests
        "max_overflow": 10,  # Allow 10 more during peak
        "pool_pre_ping": True,  # Check connection health
        "pool_recycle": 3600,  # Recycle after 1 hour
        "echo_pool": SQL_DEBUG,
        "connect_args": connect_args,
        "isolation_level": isolation_level,
    }
    pooled_engine = create_async_engine(
        str(settings.DATABASE_URI), **pooled_engine_opts
    )
    logger.info("Created pooled engine for main FastAPI app (20x better performance)")

    # 2. Create NULLPOOL engine for background tasks/CrewAI (event loop isolation)
    nullpool_engine_opts = {
        "echo": SQL_DEBUG,
        "future": True,
        "poolclass": NullPool,  # No pooling - new connection per query
        "connect_args": connect_args,
        "isolation_level": isolation_level,
    }
    nullpool_engine = create_async_engine(
        str(settings.DATABASE_URI), **nullpool_engine_opts
    )
    logger.info("Created NullPool engine for background tasks (CrewAI compatibility)")

    # Default engine selection
    # When USE_NULLPOOL=true, default to NullPool to avoid cross-loop issues under reload
    if use_nullpool:
        logger.info(
            "USE_NULLPOOL=true - Event loop isolation mode enabled (defaulting to NullPool engine)"
        )
        engine = nullpool_engine
    else:
        logger.info(
            "USE_NULLPOOL=false - Full pooling mode enabled for maximum performance"
        )
        engine = pooled_engine

# Configure SQLite for better concurrent access.
# With NullPool this hook fires for EVERY new connection (i.e. constantly), so
# the success line logs at INFO only once and DEBUG afterwards.
_sqlite_configured_logged = False


class _PragmaConnection(Protocol):
    """The one call configure_sqlite makes on a DBAPI connection: run a PRAGMA."""

    def execute(self, sql: str) -> object: ...


def configure_sqlite(
    dbapi_connection: _PragmaConnection, connection_record: object
) -> None:
    """Configure SQLite connection for better performance and concurrency."""
    global _sqlite_configured_logged
    if str(settings.DATABASE_URI).startswith("sqlite"):
        try:
            # Set busy timeout - CRITICAL for handling locks (20 seconds based on best practices)
            dbapi_connection.execute("PRAGMA busy_timeout=20000")
            # Enable foreign keys
            dbapi_connection.execute("PRAGMA foreign_keys=ON")
            # Use WAL mode for better concurrency - MOST IMPORTANT optimization
            dbapi_connection.execute("PRAGMA journal_mode=WAL")
            # Optimize for faster writes with NORMAL synchronous (safe with WAL)
            dbapi_connection.execute("PRAGMA synchronous=NORMAL")
            # Increase cache for better performance
            dbapi_connection.execute("PRAGMA cache_size=-64000")  # 64MB cache
            # Store temp tables in memory to reduce disk I/O
            dbapi_connection.execute("PRAGMA temp_store=MEMORY")
            # Enable memory-mapped I/O for better performance
            dbapi_connection.execute("PRAGMA mmap_size=268435456")  # 256MB mmap
            # Auto checkpoint at 1000 pages to balance performance and WAL size
            dbapi_connection.execute("PRAGMA wal_autocheckpoint=1000")
            # Optimize page size for better performance
            dbapi_connection.execute("PRAGMA page_size=4096")
            if not _sqlite_configured_logged:
                logger.info(
                    "SQLite configured with WAL mode and optimizations (per-connection; further lines at DEBUG)"
                )
                _sqlite_configured_logged = True
            else:
                logger.debug("SQLite connection configured (WAL + optimizations)")
        except (
            Exception
        ) as e:  # noqa: BLE001 - a PRAGMA failure is logged, never raised into connect
            logger.exception("Failed to configure SQLite connection: %s", e)


# Apply SQLite configuration to all engines
if str(settings.DATABASE_URI).startswith("sqlite"):
    # For async engine, we need to listen to the sync_engine property
    event.listen(engine.sync_engine, "connect", configure_sqlite)
    logger.info("Applied SQLite configuration event listener to main engine")

    # Also apply to pooled and nullpool engines if they exist (PostgreSQL only)
    if "pooled_engine" in locals():
        event.listen(pooled_engine.sync_engine, "connect", configure_sqlite)
        logger.info("Applied SQLite configuration to pooled engine")
    if "nullpool_engine" in locals():
        event.listen(nullpool_engine.sync_engine, "connect", configure_sqlite)
        logger.info("Applied SQLite configuration to nullpool engine")

# Sync engine removed - everything is async now
# All database operations must use async sessions

# Create session factories for both engines (avoid recreating on each request)
# Main session factory (uses default engine based on USE_NULLPOOL setting)
_local_session_factory = async_sessionmaker(
    engine,
    expire_on_commit=False,
    autoflush=False,  # Disable autoflush to prevent SQLite locking issues
    autocommit=False,  # Explicit transaction control
)


# Anything that, called with no arguments, returns a new AsyncSession.
_SessionFactory = Callable[[], AsyncSession]


class _SwappableSessionFactory:
    """Wrapper around async_sessionmaker that can be hot-swapped to Lakebase.

    Every module that does ``from src.db.session import async_session_factory``
    receives a reference to the **same** mutable instance.  Calling
    ``async_session_factory.activate_lakebase(lakebase_sessionmaker)`` replaces
    the underlying factory so that *all* existing callers automatically start
    producing Lakebase sessions — zero call-site changes required.
    """

    def __init__(self, default_factory: _SessionFactory) -> None:
        self._factory = default_factory
        self._is_lakebase = False
        self._on_swap_callbacks: list[Callable[[], object]] = []

    # --- async_sessionmaker-compatible interface ---

    def __call__(self) -> AsyncSession:
        """Return a new AsyncSession (same as async_sessionmaker.__call__).

        On file SQLite, a session opened from a loop other than the owner takes a
        private connection (see ``foreign_loop_session_factory``)."""
        if not self._is_lakebase:
            private = foreign_loop_session_factory()
            if private is not None:
                return private()
        return self._factory()

    # --- swap-invalidation hooks ---

    def register_on_swap(self, callback: Callable[[], object]) -> None:
        """Register a zero-arg callback fired whenever the active DB is swapped
        (Lakebase activate/deactivate). Use it to flush in-memory caches keyed to
        the OLD database — e.g. ExecutionService's execution registry — so a
        status lookup after a swap doesn't serve/poll rows that only existed in
        the previous DB (the 'Execution not found' 404 storm)."""
        self._on_swap_callbacks.append(callback)

    def _fire_swap_callbacks(self) -> None:
        for cb in self._on_swap_callbacks:
            try:
                cb()
            except Exception as e:
                # One failing cache hook must not block the swap itself.
                logger.warning(
                    "[SESSION FACTORY] on-swap cache hook failed: %s", e, exc_info=True
                )

    # --- hot-swap API ---

    def activate_lakebase(self, lakebase_factory: _SessionFactory) -> None:
        """Replace the underlying factory with a Lakebase-backed one."""
        changed = not self._is_lakebase
        self._factory = lakebase_factory
        self._is_lakebase = True
        logger.info("[SESSION FACTORY] Swapped to Lakebase engine")
        # Only on an actual transition — activate_lakebase can be called more
        # than once (startup + per-request router); firing every time would
        # wipe live caches needlessly.
        if changed:
            self._fire_swap_callbacks()

    def deactivate_lakebase(self) -> None:
        """Revert to the local (SQLite / PG) factory."""
        changed = self._is_lakebase
        self._factory = _local_session_factory
        self._is_lakebase = False
        logger.info("[SESSION FACTORY] Reverted to local engine")
        if changed:
            self._fire_swap_callbacks()

    @property
    def is_lakebase(self) -> bool:
        return self._is_lakebase


async_session_factory = _SwappableSessionFactory(_local_session_factory)

# ContextVar holding the current request-scoped session (set by DI providers)
_request_session: ContextVar[Optional[AsyncSession]] = ContextVar(
    "_request_session", default=None
)

# The asyncio Task that OWNS the request-scoped session above — recorded when the
# session is published so reuse can be scoped to the owning task.
#
# `asyncio.create_task` copies the current context (both vars) into the child, so
# a task spawned mid-request would otherwise see `_request_session` and reuse the
# request's connection — which the request is still using or has since closed, so
# on Lakebase/asyncpg it raises "another operation is in progress" and on SQLite
# "Cannot operate on a closed database". A child task has a DIFFERENT
# `current_task()`, so comparing against this owner lets `routed_scoped_session`
# reuse the session only for code running in the request's OWN task and route a
# fresh connection for everything spawned off it. Callers can no longer forget to
# detach — the primitive is safe by default.
_request_session_owner: ContextVar[Optional["asyncio.Task[object]"]] = ContextVar(
    "_request_session_owner", default=None
)


_RequestSessionTokens = Tuple[
    Token[Optional[AsyncSession]], Optional[Token[Optional["asyncio.Task[object]"]]]
]


def _enter_request_session(session: AsyncSession) -> _RequestSessionTokens:
    """Publish ``session`` as the request-scoped session, owned by the CURRENT task.

    Returns opaque tokens to hand back to :func:`_exit_request_session`. Every
    site that sets ``_request_session`` goes through here so the session and its
    owner can never drift apart. Recording the owner is what makes reuse
    task-scoped (see ``_request_session_owner``)."""
    session_token = _request_session.set(session)
    owner_token: Optional[Token[Optional["asyncio.Task[object]"]]] = None
    # No running loop is not fatal: reuse just won't match.
    with contextlib.suppress(RuntimeError):
        owner_token = _request_session_owner.set(asyncio.current_task())
    return session_token, owner_token


def _exit_request_session(tokens: _RequestSessionTokens) -> None:
    """Undo :func:`_enter_request_session`. Tolerates a token created in a
    different async context (generator GC'd or cancelled across tasks)."""
    session_token, owner_token = tokens
    try:
        _request_session.reset(session_token)
    except ValueError:
        pass
    if owner_token is not None:
        try:
            _request_session_owner.reset(owner_token)
        except ValueError:
            pass


# ── Isolated DB session on a PRIVATE connection ───────────────────────────
# SQLite runs on a SINGLE shared connection (StaticPool — see
# get_sqlite_poolclass). SQLite transactions are per-connection, but every
# AsyncSession in the process checks out that one connection, so concurrent
# sessions corrupt each other's transaction boundaries: a concurrent
# rollback/close can silently discard another session's just-committed (or
# pending) writes. That bit progressive crew generation — across the
# seconds-long per-task LLM calls, a concurrent request's session on the shared
# connection clobbered a committed agent row, so the next task INSERT failed the
# agent_id foreign key ("FOREIGN KEY constraint failed"). A session on its OWN
# connection (its own aiosqlite queue) is immune to that interference.
# PostgreSQL/Lakebase already give each pooled checkout a private connection, so
# this only needs special handling for SQLite.
_isolated_sqlite_engine: Optional[AsyncEngine] = None
_isolated_sqlite_session_factory: Optional[async_sessionmaker[AsyncSession]] = None


def _get_isolated_sqlite_session_factory() -> async_sessionmaker[AsyncSession]:
    """Lazily build a NullPool engine + sessionmaker on a private connection.

    NullPool hands out a FRESH aiosqlite connection per checkout (closed on
    return), so the caller's whole unit of work runs on a connection no other
    session touches. Only one such connection is added per crew-generation run
    (not the per-query NullPool storm that the 205b5f57 StaticPool switch was
    reverting), and it sits idle/lock-free between the per-entity commits, so
    WAL + busy_timeout absorb the brief write-lock overlap with the shared
    connection.
    """
    global _isolated_sqlite_engine, _isolated_sqlite_session_factory
    if _isolated_sqlite_session_factory is None:
        _isolated_sqlite_engine = create_async_engine(
            str(settings.DATABASE_URI),
            echo=SQL_DEBUG,
            future=True,
            poolclass=NullPool,
            connect_args={**connect_args, "check_same_thread": False},
        )
        # Apply the same PRAGMAs (foreign_keys=ON, WAL, busy_timeout) as the main engine.
        event.listen(_isolated_sqlite_engine.sync_engine, "connect", configure_sqlite)
        _isolated_sqlite_session_factory = async_sessionmaker(
            _isolated_sqlite_engine,
            expire_on_commit=False,
            autoflush=False,
            autocommit=False,
        )
    return _isolated_sqlite_session_factory


def foreign_loop_session_factory() -> Optional[async_sessionmaker[AsyncSession]]:
    """The private-connection factory when the CURRENT loop must not use the
    shared SQLite connection; otherwise None (use the shared engine).

    Call it from the loop that is about to await the session. It is the single
    decision point for "shared or private" on SQLite, used by
    ``_SwappableSessionFactory``, ``get_local_db`` and
    ``execute_db_operation_with_fresh_engine``. Postgres and ``:memory:`` always
    get None, so their behaviour is unchanged.
    """
    if sqlite_loop_ownership.needs_private_connection(str(settings.DATABASE_URI)):
        return _get_isolated_sqlite_session_factory()
    return None


# Sync session factory for non-async contexts (e.g. CrewAI guardrail callbacks).
# Uses the sync_engine underlying the async engine.
from sqlalchemy.orm import (  # noqa: E402 - import follows module initialization
    sessionmaker as sync_sessionmaker,
)

sync_session_factory = sync_sessionmaker(
    engine.sync_engine,
    expire_on_commit=False,
    autoflush=False,
    autocommit=False,
)
