"""What the Database Management page reports about the active database.

Pure shapes and rules for ``management.DatabaseManagementService.get_database_info``:
the table overview every backend returns, and when the stored Lakebase
configuration counts as the active backend. Nothing here reads the database.
"""

from dataclasses import dataclass
from typing import Mapping

#: Reported when Lakebase is configured but the session fell back to another DB.
LAKEBASE_CONNECTION_FAILED = (
    "Lakebase is configured but the connection failed. "
    "The app is temporarily using the fallback database. "
    "Check your Databricks credentials."
)


@dataclass(frozen=True)
class LakebaseStatus:
    """What the stored Lakebase configuration says about the active backend."""

    enabled: bool = False
    instance: object = None
    endpoint: object = ""


def lakebase_is_enabled(config: Mapping[str, object]) -> bool:
    """Lakebase is only truly enabled once its migration is completed.

    This matches the logic in database_router.is_lakebase_enabled().
    """
    migrated = (
        config.get("migration_completed", False)
        or config.get("database_type") == "lakebase"
        or config.get("instance_status") == "READY"
    )
    return bool(config.get("enabled", False) and config.get("endpoint") and migrated)


def lakebase_status(config: Mapping[str, object]) -> LakebaseStatus:
    """The status a stored Lakebase configuration describes (empty: disabled)."""
    if not config:
        return LakebaseStatus()
    return LakebaseStatus(
        enabled=lakebase_is_enabled(config),
        instance=config.get("instance_name"),
        endpoint=config.get("endpoint", ""),
    )


def info_summary(
    database_type: str, info_result: Mapping[str, object]
) -> dict[str, object]:
    """The table overview every database reports."""
    return {
        "success": True,
        "database_type": database_type,
        "tables": info_result.get("tables", {}),
        "total_tables": info_result.get("total_tables", 0),
        "memory_backends": info_result.get("memory_backends", []),
    }
