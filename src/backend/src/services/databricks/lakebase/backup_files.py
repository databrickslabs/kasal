"""Backup files in a Databricks volume: where they live, what they are, and
which database may restore them.

Pure rules used by ``management.DatabaseManagementService`` for export and
import. Nothing here reads the database, the volume or the environment.
"""

from dataclasses import dataclass
from typing import Optional

#: A backup file's kind, by its suffix.
BACKUP_TYPE_BY_SUFFIX = (
    (".db", "sqlite"),
    (".json", "postgres_json"),
    (".sql", "postgres_sql"),
)

#: The backup kinds each database type restores, and its name in an error.
RESTORABLE = {
    "sqlite": (("sqlite",), "SQLite"),
    "postgres": (("postgres_json", "postgres_sql"), "PostgreSQL"),
}

#: What a backup file name may not contain: it names a file in the volume,
#: never a path (path traversal).
UNSAFE_FILENAME_PARTS = ("..", "/", "\\")


@dataclass(frozen=True)
class VolumeLocation:
    """The Unity Catalog volume a backup is written to or read from."""

    catalog: str
    schema: str
    volume_name: str

    @property
    def dotted(self) -> str:
        """``catalog.schema.volume``."""
        return f"{self.catalog}.{self.schema}.{self.volume_name}"

    @property
    def files_path(self) -> str:
        """``/Volumes/catalog/schema/volume``."""
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume_name}"

    def browse_url(self, workspace_url: str) -> str:
        """The volume's page in the workspace's data explorer."""
        return (
            f"{workspace_url}/explore/data/volumes/"
            f"{self.catalog}/{self.schema}/{self.volume_name}"
        )


def is_unsafe_backup_filename(backup_filename: str) -> bool:
    """Whether ``backup_filename`` could reach outside the volume."""
    return any(part in backup_filename for part in UNSAFE_FILENAME_PARTS)


def backup_type(backup_filename: str) -> str:
    """'sqlite', 'postgres_json', 'postgres_sql' or 'unknown', by file suffix."""
    return next(
        (
            kind
            for suffix, kind in BACKUP_TYPE_BY_SUFFIX
            if backup_filename.endswith(suffix)
        ),
        "unknown",
    )


def restore_mismatch(db_type: str, kind: str) -> Optional[str]:
    """Why a ``kind`` backup cannot be restored into ``db_type``, or None.

    A database type with no rule (neither SQLite nor PostgreSQL) is not judged
    here; the caller reports it as unsupported.
    """
    rule = RESTORABLE.get(db_type)
    if rule is None or kind in rule[0]:
        return None
    return f"Cannot restore {kind} backup to {rule[1]} database"


def sqlite_backup_filename(timestamp: str) -> str:
    """A SQLite export is the database file itself: always ``.db``."""
    return f"kasal_backup_{timestamp}.db"


def postgres_backup_file(export_format: str, timestamp: str) -> tuple[str, str]:
    """(file name, repository export format) for a PostgreSQL export.

    ``export_format="sqlite"`` converts to a SQLite file; anything else
    (including the default "native") is a SQL dump.
    """
    if export_format == "sqlite":
        return sqlite_backup_filename(timestamp), "sqlite"
    return f"kasal_backup_{timestamp}.sql", "sql"
