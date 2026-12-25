"""Streaming migration flow behind ``LakebaseService.migrate_existing_data_stream``.

The flow runs as phases over a ``StreamState``: connect, prepare the schema,
migrate the data in waves, then finish. Patch points that tests replace on the
service module (engine factories, the migration service class, settings) reach
the flow through ``StreamPorts``, which the service builds at call time.
"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    AsyncGenerator,
    AsyncIterator,
    Callable,
    List,
    Optional,
    Tuple,
    TypeVar,
)

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.services.databricks.lakebase.migration_stream_state import (
    Event,
    StreamState,
    summary_events,
)
from src.services.databricks.lakebase.migration_stream_waves import (
    CompletedTable,
    WaveTargets,
    parallel_wave_items,
    sequential_table_events,
)
from src.services.databricks.lakebase.schema_health import heal_schema
from src.services.databricks.lakebase.service_port import LakebaseServicePort
from src.utils.databricks_app import database_schema

if TYPE_CHECKING:
    from src.config.settings import Settings
    from src.services.databricks.lakebase.migration import LakebaseMigrationService

T = TypeVar("T")
logger = logging.getLogger(__name__)

TABLE_MIGRATION_TIMEOUT_SECONDS = 1800
MAX_PARALLEL_TABLES = 8
STATEMENT_TIMEOUT_MS = 1_800_000


@dataclass(frozen=True)
class StreamPorts:
    """Collaborators the flow needs from the service module, resolved per call."""

    create_engine: Callable[..., Engine]
    make_lakebase_engine: Callable[..., AsyncEngine]
    migration_service_cls: Callable[..., "LakebaseMigrationService"]
    settings: "Settings"


async def _relay(events: AsyncGenerator[T, None]) -> AsyncIterator[T]:
    """Pass ``events`` through, closing it when this stream is closed.

    A nested generator must be closed where it is suspended, not left to garbage
    collection: closing it is what runs the wave pool's shutdown on a disconnect.
    """
    try:
        async for event in events:
            yield event
    finally:
        await events.aclose()


class StreamMigrationFlow:
    """One streaming migration run: holds the service and its ports."""

    def __init__(self, svc: LakebaseServicePort, ports: StreamPorts) -> None:
        self._svc = svc
        self._ports = ports

    async def run(self, st: StreamState) -> AsyncGenerator[Event, None]:
        """The phases after the header: connect, prepare, then schema-only or the data run."""
        async for event in _relay(self._stream_connect_lakebase(st)):
            yield event
        if st.stop:
            return

        async for event in _relay(self._stream_prepare_schema(st)):
            yield event

        if not st.migrate_data:
            async for event in _relay(self._stream_schema_only(st)):
                yield event
            return

        async for event in _relay(self._stream_migrate_data(st)):
            yield event
        async for event in _relay(self._stream_finish(st)):
            yield event

    async def _stream_connect_lakebase(
        self, st: StreamState
    ) -> AsyncGenerator[Event, None]:
        """Credentials, then a verified connection to Lakebase (ends the stream on failure)."""
        yield {
            "type": "progress",
            "message": "Generating database credentials...",
            "step": "auth",
        }
        cred = await self._svc.connection_service.generate_credentials(st.instance_name)
        yield {"type": "success", "message": "✅ Generated database credential"}

        # Use SPN client_id as PG username (deterministic, no guessing)
        user_email = await self._svc.connection_service.get_username()
        yield {"type": "info", "message": f"🔐 Using PG username: {user_email}"}
        st.user_email = user_email
        st.token = cred.token

        # Create sync engine with deterministic auth and statement timeout
        lakebase_engine_initial = (
            self._svc.connection_service.create_lakebase_engine_sync(
                st.endpoint,
                user_email,
                cred.token,
                statement_timeout_ms=STATEMENT_TIMEOUT_MS,
            )
        )

        # Verify connection. pg8000 wraps socket errors into DB-API errors, which
        # SQLAlchemy presents as SQLAlchemyError subclasses.
        try:
            with lakebase_engine_initial.connect() as verify_conn:
                result = verify_conn.execute(text("SELECT current_user"))
                connected_user = result.scalar()
                yield {
                    "type": "success",
                    "message": f"Connected to Lakebase as: {connected_user}",
                }
        except SQLAlchemyError as conn_err:
            yield {
                "type": "error",
                "message": f"Failed to connect to Lakebase as '{user_email}': {conn_err}",
            }
            lakebase_engine_initial.dispose()
            st.stop = True
            return
        st.lakebase_engine = lakebase_engine_initial

    async def _stream_prepare_schema(
        self, st: StreamState
    ) -> AsyncGenerator[Event, None]:
        """Source connection, table list, Lakebase schema and tables, then column reconcile."""
        # Determine source database type
        source_uri = str(self._ports.settings.DATABASE_URI)
        st.is_sqlite = "sqlite" in source_uri.lower()

        # Connect to source database
        yield {
            "type": "progress",
            "message": "📥 Connecting to source database...",
            "step": "connect_source",
        }
        if st.is_sqlite:
            # For SQLite, use sync engine
            # Ensure we're using the sync sqlite driver
            source_uri_sync = source_uri.replace("sqlite+aiosqlite://", "sqlite://")
            source_engine = self._ports.create_engine(source_uri_sync, echo=False)
            yield {
                "type": "success",
                "message": "✅ Connected to SQLite source database",
            }
        else:
            # For PostgreSQL source, use sync pg8000 driver to avoid greenlet issues
            from sqlalchemy.pool import NullPool

            source_uri_sync = source_uri.replace(
                "postgresql+asyncpg://", "postgresql+pg8000://"
            )
            source_engine = self._ports.create_engine(
                source_uri_sync, echo=False, poolclass=NullPool
            )
            yield {
                "type": "success",
                "message": "✅ Connected to PostgreSQL source database",
            }
        st.source_engine = source_engine

        # Use the connected engine for Lakebase
        yield {
            "type": "progress",
            "message": "📤 Connecting to Lakebase...",
            "step": "connect_lakebase",
        }
        lakebase_engine = st.lakebase_engine
        if lakebase_engine is None:
            raise RuntimeError("Lakebase engine was not connected")
        yield {"type": "success", "message": "✅ Connected to Lakebase"}

        # Initialize migration service
        self._svc.migration_service = self._ports.migration_service_cls(
            source_engine=source_engine,
            lakebase_engine=lakebase_engine,
            source_session=None,
        )

        # Get table list
        yield {
            "type": "progress",
            "message": "📋 Getting table list from source...",
            "step": "get_tables",
        }
        st.tables = self._svc.migration_service.get_table_list_sync(
            source_engine, st.is_sqlite
        )
        st.sorted_tables = self._svc.migration_service.get_sorted_tables(st.tables)
        yield {
            "type": "success",
            "message": f"✅ Found {len(st.tables)} tables to migrate",
        }

        # Create schema and tables
        yield {
            "type": "progress",
            "message": "🏗️ Creating schema and tables...",
            "step": "create_schema",
            "total_tables": len(st.tables),
        }
        async for event in _relay(self._stream_create_schema(st, lakebase_engine)):
            yield event

        # Create tables with streaming
        for message in self._svc.schema_service.create_tables_sync_stream(
            lakebase_engine
        ):
            yield message

        # Reconcile COLUMNS. The step above is CREATE TABLE IF NOT EXISTS: it
        # adds missing tables but leaves an existing one untouched, columns
        # included. Without this, running "Schema Only" against a schema that
        # already exists reports success while a column added to a model after
        # the instance was provisioned stays missing — which is how
        # modelconfig.thinking_budget_tokens came to 500 every model-catalogue
        # read on a live Lakebase.
        async for event in _relay(self._svc._reconcile_columns_stream(st)):
            yield event

    async def _stream_create_schema(
        self, st: StreamState, lakebase_engine: Engine
    ) -> AsyncGenerator[Event, None]:
        """Drop (when asked), create the kasal schema and grant it."""
        if st.recreate_schema:
            yield {
                "type": "progress",
                "message": "🗑️ Dropping existing kasal schema...",
            }
            drop_error = self._svc.schema_service.drop_schema_sync(
                lakebase_engine, st.user_email
            )
            yield (
                {"type": "success", "message": "✅ Dropped kasal schema"}
                if drop_error is None
                else {
                    "type": "warning",
                    "message": f"Could not drop schema: {drop_error}. Continuing...",
                }
            )

        # Create schema using schema service
        with lakebase_engine.begin() as conn:
            self._svc.schema_service.create_schema_sync(
                lakebase_engine, st.user_email, False
            )
            yield {"type": "success", "message": "✅ Created kasal schema"}

            # Grant permissions using permission service
            self._svc.permission_service.grant_all_permissions_sync(conn, st.user_email)
            yield {
                "type": "success",
                "message": f"✅ Granted schema permissions to {st.user_email}",
            }

            conn.execute(text(f"SET search_path TO {database_schema()}"))
            yield {
                "type": "success",
                "message": "✅ Set kasal schema as default search path",
            }

    async def _stream_schema_only(self, st: StreamState) -> AsyncGenerator[Event, None]:
        """Schema-only mode: seed the new instance, report the result, close engines."""
        source_engine, lakebase_engine = st.engines()
        yield {
            "type": "success",
            "message": "✅ Schema created successfully (data migration skipped)",
        }
        async for event in _relay(self._svc._seed_stream(st)):
            yield event

        start_time = datetime.utcnow()
        yield {
            "type": "result",
            "success": True,
            "message": "Schema creation completed",
            "total_tables": len(st.tables),
            "total_rows": 0,
            "duration": (datetime.utcnow() - start_time).total_seconds(),
            "migrated_tables": [],
            "failed_tables": [],
        }
        source_engine.dispose()
        lakebase_engine.dispose()

    async def _stream_migrate_data(
        self, st: StreamState
    ) -> AsyncGenerator[Event, None]:
        """Copy every table, wave by wave: sequential waves inline, larger ones in parallel."""
        yield {
            "type": "progress",
            "message": "📤 Starting data migration...",
            "step": "migrate_data",
        }
        st.start_time = datetime.utcnow()
        source_engine, lakebase_engine = st.engines()
        migration_service = self._svc.migration_service
        if migration_service is None:
            raise RuntimeError("migration service was not initialised")

        migration_waves = migration_service.get_migration_waves(st.sorted_tables)
        logger.info(
            "Data migration: %s tables in %s waves",
            len(st.sorted_tables),
            len(migration_waves),
        )
        targets = WaveTargets(
            migration_service=migration_service,
            source_engine=source_engine,
            lakebase_engine=lakebase_engine,
            is_sqlite=st.is_sqlite,
            max_parallel=MAX_PARALLEL_TABLES,
            timeout_seconds=TABLE_MIGRATION_TIMEOUT_SECONDS,
        )
        for wave_idx, wave_tables in enumerate(migration_waves):
            if len(wave_tables) <= 1:
                # Single table - no parallelism needed
                for table_name in wave_tables:
                    async for event in _relay(
                        sequential_table_events(st, table_name, targets)
                    ):
                        yield event
                continue

            async for item in _relay(
                parallel_wave_items(st, wave_idx, wave_tables, targets)
            ):
                if isinstance(item, CompletedTable):
                    async for event in _relay(
                        self._svc._record_completed_table(st, item)
                    ):
                        yield event
                else:
                    yield item

    async def _stream_finish(self, st: StreamState) -> AsyncGenerator[Event, None]:
        """Reset sequences, close engines, then the summary and the final result."""
        source_engine, lakebase_engine = st.engines()
        if st.migrated_tables:
            async for event in _relay(
                self._svc._reset_sequences_stream(st, lakebase_engine)
            ):
                yield event

        # Dispose engines
        source_engine.dispose()
        lakebase_engine.dispose()

        # Calculate summary
        duration = st.elapsed_seconds()
        failed_tables = len(st.tables) - len(st.migrated_tables)
        migration_success = failed_tables == 0

        # Note: Config update is handled by the router after migration completes
        for event in summary_events(
            st,
            st.instance_name,
            TABLE_MIGRATION_TIMEOUT_SECONDS,
            migration_success,
            duration,
        ):
            yield event

        # Final result
        yield {
            "type": "result",
            "success": migration_success,
            "migrated_tables": st.migrated_tables,
            "total_tables": len(st.migrated_tables),
            "total_rows": st.total_rows,
            "failed_tables": failed_tables,
            "failed_tables_details": st.failed_tables_list,
            "duration": duration,
            "timeout_seconds": TABLE_MIGRATION_TIMEOUT_SECONDS,
            "timestamp": datetime.utcnow().isoformat(),
        }


async def reconcile_columns_once(
    make_engine: Callable[..., AsyncEngine], st: StreamState
) -> None:
    """One non-destructive column reconcile over a short-lived engine. Raises on failure."""
    lakebase_heal_engine = make_engine(st.endpoint, st.user_email, st.token)
    try:
        async with lakebase_heal_engine.begin() as heal_conn:
            await heal_schema(heal_conn, record=False)
    finally:
        await lakebase_heal_engine.dispose()


async def seed_on_new_instance(
    make_engine: Callable[..., AsyncEngine], st: StreamState
) -> None:
    """Run the seeders (except documentation) on the new instance. Raises on failure."""
    from sqlalchemy.ext.asyncio import async_sessionmaker as _async_sessionmaker

    from src.seeds.seed_runner import run_seeders_with_factory

    lakebase_async_engine = make_engine(st.endpoint, st.user_email, st.token)

    lakebase_seed_factory = _async_sessionmaker(
        lakebase_async_engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    # Run all seeders except documentation (slow, uses embeddings)
    await run_seeders_with_factory(lakebase_seed_factory, exclude={"documentation"})

    await lakebase_async_engine.dispose()


async def reset_sequences_once(
    migration_service: "LakebaseMigrationService",
    st: StreamState,
    lakebase_engine: Engine,
) -> List[Tuple[str, bool, Optional[str]]]:
    """Run the sequence reset in a worker thread. Raises only if the executor cannot run it."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(
        None,
        migration_service.reset_sequences_sync,
        lakebase_engine,
        [str(t["table"]) for t in st.migrated_tables],
    )


def sequence_result_events(
    seq_results: List[Tuple[str, bool, Optional[str]]],
) -> List[Event]:
    """The success and warning events for one sequence-reset result."""
    events: List[Event] = []
    reset_count = sum(1 for _, ok, _ in seq_results if ok)
    if reset_count > 0:
        events.append(
            {
                "type": "success",
                "message": f"✅ Reset {reset_count} database sequence(s)",
            }
        )
    for seq_name, ok, err in seq_results:
        if not ok:
            events.append(
                {
                    "type": "warning",
                    "message": f"⚠️ Could not reset sequence {seq_name}: {err}",
                }
            )
    return events
