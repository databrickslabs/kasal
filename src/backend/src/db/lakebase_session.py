"""
Lakebase session factory for managing database connections when using Databricks Lakebase.

Uses the do_connect event pattern per Databricks Apps Cookbook for token injection,
with a background task that refreshes tokens every 50 minutes (tokens expire at 60 min).
The PG username is the SPN client_id (DATABRICKS_CLIENT_ID env var).

Authentication for Lakebase memory operations:
  - Deployed (Databricks Apps): SPN (client_id + client_secret)
  - Local dev: PAT (Personal Access Token from API Keys or environment)
  - OBO is NEVER used for Lakebase connections
"""

import asyncio
import contextlib
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, AsyncIterator, Dict, Optional

from databricks.sdk import WorkspaceClient
from sqlalchemy import event
from sqlalchemy.exc import IllegalStateChangeError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.core.exceptions import KasalError
from src.core.logger import LoggerManager
from src.db.installation_schema import act_as, installation_search_path
from src.db.lakebase_credentials import lakebase_workspace_client
from src.db.lakebase_endpoints import mint_instance_credential, resolve_dns
from src.db.lakebase_errors import (
    _is_disposed_connection_error,
)
from src.db.lakebase_errors import _is_not_found as _is_not_found
from src.db.lakebase_errors import (
    _is_request_outcome,
    _looks_like_auth_error,
)
from src.utils.databricks_app import database_role
from src.utils.telemetry import get_application_name

logger_manager = LoggerManager.get_instance()
logger = logging.getLogger(__name__)


# Token refresh interval: 50 minutes (tokens expire at 60 min, 10 min safety margin)
TOKEN_REFRESH_INTERVAL_SECONDS = 50 * 60


async def _close_quietly(session: AsyncSession) -> None:
    """Close ``session`` without ever raising from teardown.

    A session cancelled mid-operation (an aborted request) cannot run the normal
    close state machine, so it is invalidated and its connection discarded
    instead of returned dirty. The client is already gone either way.
    """
    try:
        await session.close()
    except IllegalStateChangeError:
        try:
            await session.invalidate()
            logger.debug(
                "[LAKEBASE SESSION] Session cancelled mid-operation; connection invalidated"
            )
        except Exception:
            logger.debug(
                "[LAKEBASE SESSION] Session cancelled mid-operation; abandoned to GC"
            )
    except Exception as close_err:
        # Connection may already be closed / broken (e.g. asyncpg
        # InterfaceError during concurrent cleanup).
        logger.debug(f"[LAKEBASE SESSION] Session close skipped: {close_err}")


class LakebaseSessionFactory:
    """Factory for creating Lakebase database sessions with do_connect token injection."""

    def __init__(
        self,
        instance_name: Optional[str] = None,
        user_token: Optional[str] = None,
        user_email: Optional[str] = None,
        group_id: Optional[str] = None,
    ) -> None:
        """
        Initialize Lakebase session factory.

        Args:
            instance_name: Name of the Lakebase instance
            user_token: Unused (kept for API compat). Auth uses SPN or PAT only.
            user_email: Optional user email for Lakebase authentication
            group_id: Optional group_id for PAT lookup in background threads
                     where UserContext is not available.
        """
        from src.db.lakebase_instance import resolve_lakebase_instance_name

        self.instance_name = resolve_lakebase_instance_name(instance_name)
        self.user_token = user_token
        self.user_email = user_email
        self.group_id = group_id
        self._workspace_client: Optional[WorkspaceClient] = None
        self._engine: Optional[AsyncEngine] = None
        self._session_factory: Optional[async_sessionmaker[AsyncSession]] = None
        self._token_holder: Dict[str, Any] = {"token": "", "refreshed_at": 0.0}
        self._refresh_task: Optional[asyncio.Task[None]] = None
        self._engine_loop_id: Optional[int] = (
            None  # Track which event loop owns the engine
        )

    async def _get_workspace_client(self) -> WorkspaceClient:
        """The cached Databricks workspace client for Lakebase: SPN OAuth when
        deployed, else a PAT (OBO is NEVER used; see ``db.lakebase_credentials``)."""
        if self._workspace_client:
            return self._workspace_client

        try:
            self._workspace_client = await lakebase_workspace_client(self.group_id)
            return self._workspace_client
        except Exception as e:
            logger.error(f"Failed to create workspace client: {e}")
            raise

    async def _get_username(self) -> str:
        """
        Determine the PostgreSQL username for Lakebase connections.

        Priority:
        1. SPN client_id (DATABRICKS_CLIENT_ID env var) - production / deployed apps
        2. User email if provided (from request context)
        3. Current user from workspace client (local development)

        Returns:
            Username string for PG connections

        Raises:
            ValueError: If no username can be determined
        """
        # 1. SPN client_id (production / deployed Databricks Apps)
        client_id = os.getenv("DATABRICKS_CLIENT_ID")
        if client_id:
            logger.info(f"Using SPN client_id as PG username: {client_id}")
            return client_id

        # 2. User email if provided
        if self.user_email:
            logger.info(f"Using provided email for Lakebase: {self.user_email}")
            return self.user_email

        # 3. Try to get current user from workspace client (local dev)
        try:
            w = await self._get_workspace_client()
            current_user = w.current_user.me()
            if (
                current_user
                and hasattr(current_user, "user_name")
                and current_user.user_name
            ):
                logger.info(
                    f"Using workspace current user as PG username: {current_user.user_name}"
                )
                return current_user.user_name
        except Exception as e:
            logger.warning(f"Could not get current user from workspace client: {e}")

        raise ValueError(
            "Cannot determine PG username for Lakebase. "
            "Set DATABRICKS_CLIENT_ID environment variable or ensure Databricks authentication is configured."
        )

    async def _refresh_token(self) -> str:
        """
        Generate a fresh database credential token.

        Tries provisioned DatabaseAPI first, falls back to autoscaling PostgresAPI.

        Returns:
            Fresh token string
        """
        w = await self._get_workspace_client()

        from src.utils.databricks_app import LakebaseAppResource

        installed = LakebaseAppResource.from_env()
        if installed:
            from src.db.app_resource import resource_token

            token = await resource_token(w, installed)
            self._store_token(token)
            return token

        token = mint_instance_credential(w, self.instance_name)
        self._store_token(token)
        return token

    def _store_token(self, token: str) -> None:
        """Put a fresh credential in the holder ``do_connect`` reads from."""
        self._token_holder.update(token=token, refreshed_at=time.time())

    async def _schedule_token_refresh(self) -> None:
        """Background task that refreshes the token every 50 minutes."""
        while True:
            try:
                await asyncio.sleep(TOKEN_REFRESH_INTERVAL_SECONDS)
                await self._refresh_token()
                logger.info(
                    f"Background token refresh completed for {self.instance_name}"
                )
            except asyncio.CancelledError:
                logger.info(f"Token refresh task cancelled for {self.instance_name}")
                break
            except Exception as e:
                logger.error(f"Token refresh failed for {self.instance_name}: {e}")
                # Retry after 60 seconds on failure
                await asyncio.sleep(60)

    async def get_connection_string(self) -> str:
        """
        Generate a connection string with fresh token for Lakebase.

        The connection URL uses a placeholder password — the actual token is
        injected via the do_connect event listener.

        Returns:
            PostgreSQL connection string for Lakebase
        """
        from src.utils.databricks_app import LakebaseAppResource

        installed = LakebaseAppResource.from_env()
        if installed:
            from src.db.app_resource import resource_url

            await self._refresh_token()
            return resource_url(installed)
        try:
            w = await self._get_workspace_client()

            # Try provisioned instance first, fall back to autoscaling project.
            # A provisioned instance with no DNS fails here too, rather than
            # building a URL whose host is the string "None".
            dns = resolve_dns(w, self.instance_name)
            if not dns:
                raise ValueError(
                    f"No endpoint found for Lakebase instance/project {self.instance_name}"
                )

            username = await self._get_username()

            # Refresh token into the holder
            await self._refresh_token()

            # Build URL with placeholder password (do_connect injects real token)
            connection_url = (
                f"postgresql+asyncpg://{username}:placeholder@"
                f"{dns}:5432/databricks_postgres"
            )

            return connection_url

        except Exception as e:
            logger.error(f"Error getting Lakebase connection string: {e}")
            raise

    async def create_engine(self) -> None:
        """Create or refresh the SQLAlchemy engine with do_connect token injection."""
        try:
            # Dispose of old engine if exists
            if self._engine:
                # The engine may belong to a closed event loop.
                with contextlib.suppress(Exception):
                    await self._engine.dispose()

            # Cancel old refresh task if exists
            if self._refresh_task and not self._refresh_task.done():
                try:
                    self._refresh_task.cancel()
                except RuntimeError:
                    pass  # Task belongs to a closed event loop (crew thread recreate)

            # Reset cached workspace client to force re-authentication
            self._workspace_client = None

            # Get fresh connection string (also refreshes token into holder)
            connection_url = await self.get_connection_string()

            # Check if NullPool is requested (crew threads set USE_NULLPOOL=true)
            use_nullpool = os.environ.get("USE_NULLPOOL", "").lower() == "true"

            pool_kwargs: Dict[str, Any] = {}
            if use_nullpool:
                from sqlalchemy.pool import NullPool

                pool_kwargs["poolclass"] = NullPool
                logger.info("[LAKEBASE SESSION] Using NullPool (crew thread mode)")
            else:
                pool_kwargs["pool_size"] = 5
                pool_kwargs["max_overflow"] = 10
                pool_kwargs["pool_recycle"] = 3600  # Aligned with 1-hour token expiry

            # Create engine with pool_pre_ping=False (required for do_connect pattern)
            self._engine = create_async_engine(
                connection_url,
                echo=False,
                future=True,
                pool_pre_ping=False,  # Required: conflicts with do_connect token injection
                connect_args={
                    "ssl": "require",
                    "server_settings": {
                        "jit": "off",
                        # This installation's own schema first, then public,
                        # where pgvector's type and opclass live (see
                        # db/installation_schema.py).
                        "search_path": installation_search_path(),
                        "application_name": get_application_name(),  # Kasal/0.1.0
                    },
                },
                **pool_kwargs,
            )

            # A shared schema is built and altered as its owner role, from the
            # app and from a developer's machine alike (installation_schema).
            if role := database_role():
                act_as(self._engine, role)

            # Attach do_connect event listener to inject token from holder
            token_holder = self._token_holder

            @event.listens_for(self._engine.sync_engine, "do_connect")
            def inject_token(
                dialect: Any, conn_rec: Any, cargs: Any, cparams: Dict[str, Any]
            ) -> None:
                cparams["password"] = token_holder["token"]

            # Create session factory
            self._session_factory = async_sessionmaker(
                self._engine,
                expire_on_commit=False,
                autoflush=False,
                class_=AsyncSession,
            )

            # Track which event loop owns this engine
            try:
                self._engine_loop_id = id(asyncio.get_running_loop())
            except RuntimeError:
                self._engine_loop_id = None

            # Start background token refresh task — in NullPool mode too:
            # do_connect injects the holder's token on EVERY new connection,
            # and sessions handed out via the raw _session_factory (the
            # activate_lakebase swap) never pass through get_session()'s lazy
            # refresh, so without this task their token freezes at engine
            # creation and every connection fails once it expires (~60 min).
            self._refresh_task = asyncio.create_task(self._schedule_token_refresh())

            logger.info(
                f"Created Lakebase engine for instance: {self.instance_name} (nullpool={use_nullpool})"
            )

        except Exception as e:
            logger.error(f"Error creating Lakebase engine: {e}")
            raise

    def _is_engine_loop_stale(self) -> bool:
        """Check if the engine was created in a different event loop."""
        if not self._engine or self._engine_loop_id is None:
            return True
        try:
            current_loop_id = id(asyncio.get_running_loop())
            return current_loop_id != self._engine_loop_id
        except RuntimeError:
            return True

    def _is_token_stale(self) -> bool:
        """True when the holder's credential is older than the refresh window."""
        refreshed_at: float = self._token_holder.get("refreshed_at", 0.0)
        return (time.time() - refreshed_at) >= TOKEN_REFRESH_INTERVAL_SECONDS

    @asynccontextmanager
    async def get_session(self) -> AsyncIterator[AsyncSession]:
        """
        Get a database session with Lakebase as an async context manager.
        Transaction management should be handled by the caller.

        Yields:
            AsyncSession connected to Lakebase
        """
        await self._ensure_engine()

        # Manual session lifecycle (not `async with self._session_factory()`):
        # the sessionmaker's __aexit__ close() is NOT cancellation-safe — a
        # request aborted mid-query (client disconnect) cancels the awaited DB
        # call and leaves the session's state machine mid-operation, so close()
        # raises IllegalStateChangeError ("_connection_for_bind() is already in
        # progress") out of the context manager, crashing the whole request
        # teardown. Managing the close ourselves lets us degrade gracefully.
        # create_engine() above always sets it (or raises).
        if self._session_factory is None:
            raise RuntimeError("Lakebase engine was created without a session factory")
        session = self._session_factory()
        try:
            try:
                yield session
            except GeneratorExit:
                # Client disconnected — nothing to do beyond the close below.
                pass
            except KasalError:
                # Domain HTTP errors (404/409/...) raised by request handlers are
                # normal outcomes passing through the session teardown, not DB
                # failures — the global exception handler already logs them.
                raise
            except Exception as e:
                await self._on_session_error(e)
                raise
        finally:
            await _close_quietly(session)

    async def _ensure_engine(self) -> None:
        """Build the engine when missing or on a new event loop (crew thread);
        otherwise top up a credential that aged past the refresh window."""
        if (
            not self._engine
            or not self._session_factory
            or self._is_engine_loop_stale()
        ):
            try:
                if self._is_engine_loop_stale():
                    logger.info(
                        "[LAKEBASE SESSION] Event loop changed, recreating engine"
                    )
                await self.create_engine()
            except Exception as e:
                logger.error(f"Error creating Lakebase session: {e}")
                raise
        elif self._is_token_stale():
            # Backstop for the background refresh task: if it stopped running
            # (e.g. its event loop went away in a crew thread) the holder
            # would freeze, so refresh lazily whenever the credential ages
            # past the window — do_connect injects it on each connect.
            try:
                await self._refresh_token()
            except Exception as e:
                logger.warning(
                    f"[LAKEBASE SESSION] Lazy token refresh failed (will retry next op): {e}"
                )

    async def _on_session_error(self, e: Exception) -> None:
        """React to an error raised inside a session; the caller re-raises it.

        A request-shape problem (an empty body → 422, other 4xx) passes WITHOUT
        the session-error log — the global exception handler renders it. That is
        what turned an empty chat-message body into a noisy "Error in Lakebase
        session: 1 validation error" ERROR line. A token/auth error recreates the
        engine so the caller can retry with a fresh session.
        """
        if _is_request_outcome(e):
            return
        if _looks_like_auth_error(e):
            logger.info("Token may have expired, refreshing and recreating engine...")
            await self.create_engine()
            return
        # A connection the server closed is handled by the caller (flow
        # soft-complete, dispose-and-retry): a warning, not an ERROR line.
        if _is_disposed_connection_error(e):
            logger.warning("Error in Lakebase session: %s", e)
        else:
            logger.error("Error in Lakebase session: %s", e)

    async def dispose(self) -> None:
        """Dispose of the engine, cancel refresh task, and clean up resources."""
        if self._refresh_task and not self._refresh_task.done():
            try:
                self._refresh_task.cancel()
                await self._refresh_task
            except (asyncio.CancelledError, RuntimeError):
                pass  # RuntimeError: task belongs to a closed/foreign event loop
            self._refresh_task = None

        if self._engine:
            # The engine may belong to a closed event loop.
            with contextlib.suppress(Exception):
                await self._engine.dispose()
            self._engine = None
            self._session_factory = None
            self._engine_loop_id = None
            logger.info(f"Disposed Lakebase engine for instance {self.instance_name}")


# Global instance for the main event loop (API endpoints)
_lakebase_factory: Optional[LakebaseSessionFactory] = None

# Thread-local factory for crew threads (each thread gets its own factory/engine)
_thread_local = threading.local()


async def dispose_lakebase_factory() -> None:
    """
    Dispose the global Lakebase session factory and reset it.

    This must be called when:
    - Switching FROM Lakebase to regular DB (disable)
    - Switching TO Lakebase (enable) to force fresh connection
    - Any config change that affects Lakebase connection parameters

    Without this, stale engines/tokens persist and new requests
    continue using the old backend.
    """
    global _lakebase_factory
    if _lakebase_factory:
        try:
            await _lakebase_factory.dispose()
            logger.info("Disposed global Lakebase session factory")
        except Exception as e:
            logger.warning(f"Error disposing Lakebase factory: {e}")
        finally:
            _lakebase_factory = None
    else:
        logger.debug("No Lakebase factory to dispose")


async def dispose_thread_local_lakebase_factory() -> None:
    """Dispose the CURRENT thread's Lakebase factory, if any.

    Call this on the SAME event loop the factory's engine was created on, right
    before that loop closes. A crew/tool sync->async bridge (``run_async``) spins
    up a fresh loop per call; ``get_lakebase_session`` binds a thread-local engine
    (and its token-refresh task) to that loop. ``asyncio.run`` then closes the loop
    WITHOUT disposing the engine, so the asyncpg connection and refresh task are
    orphaned on a dead loop — and the next Lakebase op on that thread-local factory
    (e.g. the flow HITL gate creating its approval row) fails with
    "This transaction is closed" / "Event loop is closed". Disposing here, inside
    the bridge's own loop, means nothing is left dangling for the next caller.
    """
    factory = getattr(_thread_local, "factory", None)
    if factory is None:
        return
    try:
        await factory.dispose()
    except Exception as e:  # noqa: BLE001 — teardown must never raise
        logger.warning(f"Error disposing thread-local Lakebase factory: {e}")
    finally:
        _thread_local.factory = None


def _is_crew_thread() -> bool:
    """Check if we're running in a crew thread (USE_NULLPOOL indicates sync-async bridge)."""
    return os.environ.get("USE_NULLPOOL", "").lower() == "true"


async def dispose_current_lakebase_factory() -> None:
    """Dispose the Lakebase factory this caller uses, so the next session reconnects.

    In crew/flow subprocess threads only THIS thread's factory is disposed; the
    shared global factory is touched only off those threads, where no concurrent
    traffic can be disrupted mid-flight.
    """
    if _is_crew_thread():
        await dispose_thread_local_lakebase_factory()
    else:
        await dispose_lakebase_factory()


@asynccontextmanager
async def get_lakebase_session(
    instance_name: Optional[str] = None,
    user_token: Optional[str] = None,
    user_email: Optional[str] = None,
    group_id: Optional[str] = None,
) -> AsyncGenerator[AsyncSession, None]:
    """
    Get a Lakebase database session with proper transaction management.

    Authentication: Uses SPN (deployed) or PAT (local dev). OBO is never used.
    The user_token parameter is accepted for API compatibility but not used for auth.

    For crew threads (USE_NULLPOOL=true), uses a thread-local factory to avoid
    event loop conflicts with the main application's factory.

    Args:
        instance_name: Optional instance name override
        user_token: Accepted for API compat, not used for authentication
        user_email: Optional user email for Lakebase authentication
        group_id: Optional group_id for PAT lookup in background threads
                 where UserContext is not available.

    Yields:
        AsyncSession connected to Lakebase
    """
    instance_name = _session_instance_name(instance_name)

    # Crew threads: use thread-local factory to avoid event loop conflicts
    if _is_crew_thread():
        factory = _thread_local_factory_for(instance_name, user_email, group_id)
    else:
        factory = await _global_factory_for(instance_name, user_email, group_id)

    async with factory.get_session() as session:
        try:
            yield session
            await session.commit()
        except GeneratorExit:
            # Client disconnected — skip commit/rollback to avoid
            # asyncpg "another operation is in progress" errors.
            pass
        except Exception:
            # Never swallow a failed transaction as a connection teardown race.
            await _rollback_logged(session)
            raise
        finally:
            # Connection may already be closed or in a broken state (e.g. asyncpg
            # InterfaceError during concurrent cleanup). Swallow it so it does not
            # mask the original error.
            with contextlib.suppress(Exception):
                await session.close()


def _session_instance_name(instance_name: Optional[str]) -> str:
    """The Apps resource's endpoint (or host) when bound, else the configured
    name, else the Apps binding; never an invented one."""
    from src.utils.databricks_app import LakebaseAppResource

    installed = LakebaseAppResource.from_env()
    if installed:
        return installed.endpoint or installed.host

    from src.db.lakebase_instance import resolve_lakebase_instance_name

    return resolve_lakebase_instance_name(instance_name)


def _thread_local_factory_for(
    instance_name: str, user_email: Optional[str], group_id: Optional[str]
) -> LakebaseSessionFactory:
    """This crew thread's factory, rebuilt when the instance changed."""
    factory: Optional[LakebaseSessionFactory] = getattr(_thread_local, "factory", None)
    if not factory or factory.instance_name != instance_name:
        factory = LakebaseSessionFactory(
            instance_name, user_email=user_email, group_id=group_id
        )
        _thread_local.factory = factory
        logger.info(
            f"[LAKEBASE SESSION] Created thread-local factory for crew thread (instance: {instance_name}, group_id={group_id})"
        )
    return factory


async def _global_factory_for(
    instance_name: str, user_email: Optional[str], group_id: Optional[str]
) -> LakebaseSessionFactory:
    """The main event loop's shared factory, rebuilt when the instance changed
    and its engine recreated when a different user email arrives."""
    global _lakebase_factory
    if not _lakebase_factory or _lakebase_factory.instance_name != instance_name:
        _lakebase_factory = LakebaseSessionFactory(
            instance_name, user_email=user_email, group_id=group_id
        )

    if user_email and _lakebase_factory.user_email != user_email:
        _lakebase_factory.user_email = user_email
        # Force engine recreation with new email
        await _lakebase_factory.create_engine()
    return _lakebase_factory


async def _rollback_logged(session: AsyncSession) -> None:
    """Roll back a failed transaction; a failing rollback is logged, not raised,
    so the caller re-raises the ORIGINAL error."""
    try:
        await session.rollback()
    except Exception:
        logger.exception("Rollback failed after Lakebase transaction failure")
