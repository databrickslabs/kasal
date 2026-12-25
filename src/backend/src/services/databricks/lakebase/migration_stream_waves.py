"""Table waves for the streaming Lakebase migration.

A wave is a set of tables with no foreign-key dependency between them. A
single-table wave runs inline; a larger one runs on a thread pool and is
polled until every table has finished, has failed, or the wave deadline
passes.

The polling loop hands each finished future back as a ``CompletedTable``
instead of reading its result here. The caller reads it under its own error
guard, so a failing table is recorded as that table's failure and the wave
keeps going.
"""

import asyncio
import logging
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import TYPE_CHECKING, AsyncGenerator, Dict, Optional, Sequence, Tuple, Union

from sqlalchemy.engine import Engine

from src.services.databricks.lakebase.migration_stream_state import (
    Event,
    StreamState,
    failed_table_entry,
)

if TYPE_CHECKING:
    from src.services.databricks.lakebase.migration import LakebaseMigrationService

logger = logging.getLogger(__name__)

#: Seconds between "still waiting" events while a parallel wave is in flight.
HEARTBEAT_INTERVAL_SECONDS = 15.0
#: How long one poll of a parallel wave blocks before yielding to the loop.
POLL_SECONDS = 0.5


@dataclass(frozen=True)
class CompletedTable:
    """A finished table of a parallel wave, for the caller to record."""

    future: "Future[Tuple[int, Optional[str]]]"
    table: str
    elapsed: float


WaveItem = Union[Event, CompletedTable]


@dataclass(frozen=True)
class WaveTargets:
    """The engines, migrator and limits every table of a wave is copied with."""

    migration_service: "LakebaseMigrationService"
    source_engine: Engine
    lakebase_engine: Engine
    is_sqlite: bool
    max_parallel: int
    timeout_seconds: int


@dataclass
class _WaveRun:
    """One parallel wave in flight: its futures, start times and deadline."""

    wave_number: int
    futures: Dict["Future[Tuple[int, Optional[str]]]", str]
    table_start_times: Dict[str, float]
    timeout_seconds: int


async def sequential_table_events(
    st: StreamState, table_name: str, targets: WaveTargets
) -> AsyncGenerator[Event, None]:
    """Migrate one table inline and yield its start and outcome events."""
    st.migrated_count += 1
    yield {
        "type": "table_start",
        "message": f"Migrating table {table_name}...",
        "table": table_name,
        "progress": st.migrated_count,
        "total": len(st.sorted_tables),
    }

    t0 = time.monotonic()
    loop = asyncio.get_event_loop()
    row_count, error = await loop.run_in_executor(
        None,
        targets.migration_service.migrate_table_data_sync,
        table_name,
        targets.source_engine,
        targets.lakebase_engine,
        targets.is_sqlite,
    )
    elapsed = time.monotonic() - t0
    st.table_durations[table_name] = elapsed

    if error:
        st.failed_tables_list.append(failed_table_entry(table_name, error))
        yield table_error_event(table_name, error, elapsed)
    else:
        st.migrated_tables.append({"table": table_name, "rows": row_count})
        st.total_rows += row_count
        yield table_complete_event(st, table_name, row_count, elapsed)


def table_error_event(table_name: str, error: str, elapsed: float) -> Event:
    """The ``table_error`` event for a table that returned an error string."""
    error_type = failed_table_entry(table_name, error)["error_type"]
    return {
        "type": "table_error",
        "message": f"❌ Error migrating table {table_name} ({elapsed:.1f}s): {error}",
        "table": table_name,
        "error": error,
        "error_type": error_type,
        "duration": round(elapsed, 2),
    }


def table_complete_event(
    st: StreamState, table_name: str, row_count: int, elapsed: float
) -> Event:
    """The ``table_complete`` event for a table that migrated its rows."""
    return {
        "type": "table_complete",
        "message": f"✓ Migrated {row_count} rows from {table_name} ({elapsed:.1f}s)",
        "table": table_name,
        "rows": row_count,
        "progress": st.migrated_count,
        "total": len(st.sorted_tables),
        "duration": round(elapsed, 2),
    }


def _timeout_events(
    st: StreamState,
    wave: _WaveRun,
    pending: "set[Future[Tuple[int, Optional[str]]]]",
) -> list[Event]:
    """Report every in-flight table of a wave as timed out, and cancel it."""
    futures = wave.futures
    in_flight_names = sorted(futures[f] for f in pending)
    logger.error(
        "Wave %d TIMEOUT after %ss. Timed-out tables: %s",
        wave.wave_number,
        wave.timeout_seconds,
        in_flight_names,
    )
    events: list[Event] = []
    for fut in list(pending):
        tname = futures[fut]
        elapsed = time.monotonic() - wave.table_start_times[tname]
        st.table_durations[tname] = elapsed
        fut.cancel()
        st.migrated_count += 1
        timeout_error = f"TIMEOUT migrating table {tname} after {elapsed:.1f}s"
        st.failed_tables_list.append(
            {
                "table": tname,
                "error": timeout_error,
                "error_type": "TimeoutError",
            }
        )
        events.append(
            {
                "type": "table_error",
                "message": f"⏰ {timeout_error}",
                "table": tname,
                "error": timeout_error,
                "error_type": "TimeoutError",
                "duration": round(elapsed, 2),
            }
        )
    return events


async def parallel_wave_items(
    st: StreamState,
    wave_index: int,
    wave_tables: Sequence[str],
    targets: WaveTargets,
) -> AsyncGenerator[WaveItem, None]:
    """Migrate a wave's tables on a thread pool, yielding events and results.

    Yields events for the caller to pass on, and ``CompletedTable`` items for
    it to record. Ends when the wave is done or its deadline has passed.
    """
    wave_number = wave_index + 1
    timeout_seconds = targets.timeout_seconds
    n_workers = min(len(wave_tables), targets.max_parallel)
    yield {
        "type": "info",
        "message": f"⚡ Wave {wave_number}: migrating {len(wave_tables)} tables in parallel (timeout={timeout_seconds}s)",
    }

    with ThreadPoolExecutor(max_workers=n_workers) as executor:
        table_start_times: Dict[str, float] = {}
        futures: Dict[Future[Tuple[int, Optional[str]]], str] = {}
        for tname in wave_tables:
            table_start_times[tname] = time.monotonic()
            fut = executor.submit(
                targets.migration_service.migrate_table_data_sync,
                tname,
                targets.source_engine,
                targets.lakebase_engine,
                targets.is_sqlite,
            )
            futures[fut] = tname

        wave = _WaveRun(wave_number, futures, table_start_times, timeout_seconds)
        pending = set(futures.keys())
        deadline = time.monotonic() + timeout_seconds
        last_heartbeat = time.monotonic()

        while pending:
            remaining_time = deadline - time.monotonic()
            if remaining_time <= 0:
                for event in _timeout_events(st, wave, pending):
                    yield event
                break

            # Short poll so the event loop is not starved during long migrations.
            done, pending = wait(
                pending, timeout=POLL_SECONDS, return_when=FIRST_COMPLETED
            )
            await asyncio.sleep(0)

            if not done:
                if time.monotonic() - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS:
                    last_heartbeat = time.monotonic()
                    in_flight_names = sorted(futures[f] for f in pending)
                    wave_elapsed = (
                        time.monotonic() - table_start_times[in_flight_names[0]]
                    )
                    yield {
                        "type": "info",
                        "message": f"⏳ Waiting for {len(pending)} tables ({wave_elapsed:.0f}s elapsed): {', '.join(in_flight_names)}",
                    }
                continue

            for future in done:
                table_name = futures[future]
                elapsed = time.monotonic() - table_start_times[table_name]
                st.table_durations[table_name] = elapsed
                st.migrated_count += 1
                yield CompletedTable(future=future, table=table_name, elapsed=elapsed)

            if pending:
                in_flight_names = sorted(futures[f] for f in pending)
                logger.info(
                    "Wave %d: %d tables still in-flight: %s",
                    wave_number,
                    len(pending),
                    in_flight_names,
                )


def completed_table_events(
    st: StreamState, item: CompletedTable, row_count: int, error: Optional[str]
) -> list[Event]:
    """Events and state updates for a finished parallel table with a result."""
    if error:
        st.failed_tables_list.append(failed_table_entry(item.table, error))
        return [table_error_event(item.table, error, item.elapsed)]
    st.migrated_tables.append({"table": item.table, "rows": row_count})
    st.total_rows += row_count
    return [table_complete_event(st, item.table, row_count, item.elapsed)]


def raised_table_events(
    st: StreamState, item: CompletedTable, exc: Exception
) -> list[Event]:
    """Events and state updates for a parallel table whose migration raised."""
    st.failed_tables_list.append(
        {
            "table": item.table,
            "error": str(exc),
            "error_type": type(exc).__name__,
        }
    )
    return [
        {
            "type": "table_error",
            "message": f"❌ Error migrating table {item.table} ({item.elapsed:.1f}s): {exc}",
            "table": item.table,
            "error": str(exc),
            "error_type": type(exc).__name__,
            "duration": round(item.elapsed, 2),
        }
    ]
