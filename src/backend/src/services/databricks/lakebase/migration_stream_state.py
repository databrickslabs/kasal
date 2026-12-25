"""Shared state and pure event builders for the streaming Lakebase migration.

Nothing here touches a database or a patched service-module name. The
streaming migration in ``service.py`` drives these pieces and yields the
events they describe, so the wire format lives in one place.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional

from sqlalchemy.engine import Engine

#: One streamed progress event (``{"type": ..., "message": ..., ...}``).
Event = Dict[str, object]


@dataclass
class StreamState:
    """Counters and results shared by the phases of one streaming migration."""

    instance_name: str
    endpoint: str
    recreate_schema: bool
    migrate_data: bool
    user_email: str = ""
    token: str = ""
    is_sqlite: bool = False
    tables: List[str] = field(default_factory=list)
    sorted_tables: List[str] = field(default_factory=list)
    migrated_tables: List[Dict[str, object]] = field(default_factory=list)
    failed_tables_list: List[Dict[str, str]] = field(default_factory=list)
    table_durations: Dict[str, float] = field(default_factory=dict)
    total_rows: int = 0
    migrated_count: int = 0
    start_time: Optional[datetime] = None
    source_engine: Optional[Engine] = None
    lakebase_engine: Optional[Engine] = None
    #: Set when a phase has already emitted the final events and the stream
    #: should end without running the remaining phases.
    stop: bool = False

    def engines(self) -> tuple[Engine, Engine]:
        """The source and Lakebase engines; set by the connect phases."""
        if self.source_engine is None or self.lakebase_engine is None:
            raise RuntimeError("migration engines are not connected yet")
        return self.source_engine, self.lakebase_engine

    def elapsed_seconds(self) -> float:
        """Seconds since ``start_time`` was set (the data phase began)."""
        if self.start_time is None:
            raise RuntimeError("migration start time was not recorded")
        return (datetime.utcnow() - self.start_time).total_seconds()


def error_type_of(error: str) -> str:
    """The leading ``Type:`` of an error string, or ``Unknown``."""
    return error.split(":")[0] if ":" in error else "Unknown"


def failed_table_entry(table: str, error: str) -> Dict[str, str]:
    """One ``failed_tables`` record for a table whose migration returned an error."""
    return {"table": table, "error": error, "error_type": error_type_of(error)}


def summary_events(
    st: StreamState,
    instance_name: str,
    timeout_seconds: int,
    migration_success: bool,
    duration: float,
) -> List[Event]:
    """The summary block that closes the stream, before the final result."""
    events: List[Event] = [{"type": "info", "message": "=" * 80}]
    failed_tables = len(st.tables) - len(st.migrated_tables)
    if migration_success:
        events.append(
            {
                "type": "complete",
                "message": "🎉 LAKEBASE MIGRATION COMPLETED SUCCESSFULLY!",
            }
        )
        events.append(
            {
                "type": "success",
                "message": "🔄 Lakebase has been automatically enabled - all future database operations will use Lakebase",
            }
        )
    else:
        events.append(
            {
                "type": "warning",
                "message": f"⚠️ LAKEBASE MIGRATION COMPLETED WITH ERRORS! {failed_tables} table(s) failed.",
            }
        )
        if st.failed_tables_list:
            events.append({"type": "info", "message": "Failed tables:"})
            events.extend(
                {
                    "type": "error",
                    "message": f"  • {failed['table']}: {failed['error_type']} - {failed['error']}",
                }
                for failed in st.failed_tables_list
            )
        events.append(
            {
                "type": "warning",
                "message": "⚠️ Lakebase was NOT enabled due to migration errors",
            }
        )

    events.append({"type": "info", "message": "📊 Summary:"})
    events.append(
        {
            "type": "info",
            "message": f"  • Tables migrated: {len(st.migrated_tables)}/{len(st.tables)}",
        }
    )
    events.append({"type": "info", "message": f"  • Total rows: {st.total_rows:,}"})
    events.append({"type": "info", "message": f"  • Duration: {duration:.2f} seconds"})
    events.append(
        {
            "type": "info",
            "message": f"  • Timeout per table: {timeout_seconds}s",
        }
    )
    events.append({"type": "info", "message": f"  • Instance: {instance_name}"})
    events.append({"type": "info", "message": "  • Status: READY"})

    # Show 5 slowest tables for observability
    if st.table_durations:
        slowest = sorted(st.table_durations.items(), key=lambda x: x[1], reverse=True)[
            :5
        ]
        events.append({"type": "info", "message": "  ⏱️ Slowest tables:"})
        for tbl, dur in slowest:
            events.append({"type": "info", "message": f"    • {tbl}: {dur:.2f}s"})

    events.append({"type": "info", "message": "=" * 80})
    return events
