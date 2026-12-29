"""The backup files already in a volume: list them, delete one, keep the newest.

``DatabaseBackupRepository`` inherits these. They talk to the volume through
the repository's ``volume_repo`` and never touch a database session.

Each public method turns any failure into a result for the caller (an empty
list, or ``success: False``) and logs it with its traceback, because a backup
listing that cannot be read must not break the page that shows it.
"""

from datetime import datetime
from typing import Dict, List, Optional, TypedDict

from src.core.logger import LoggerManager
from src.repositories.databricks_volume_repository import DatabricksVolumeRepository

logger = LoggerManager.get_instance().system

# What each backup file is, by its suffix; files with any other suffix are not
# backups and stay out of the listing.
_BACKUP_TYPES = (
    (".db", "sqlite"),
    (".json", "postgres_json"),
    (".sql", "postgres_sql"),
)
_TIMESTAMP_FORMAT = "%Y%m%d_%H%M%S"


class VolumeEntry(TypedDict, total=False):
    """One row of ``DatabricksVolumeRepository.list_volume_contents()``."""

    name: str
    path: Optional[str]
    is_directory: bool
    file_size: Optional[int]
    modification_time: Optional[int]


class StoredBackup(TypedDict):
    """A backup file in the volume, as ``list_backups`` reports it."""

    filename: str
    path: Optional[str]
    size: int
    created_at: datetime
    backup_type: str


def _backup_type(filename: str) -> Optional[str]:
    """The kind of backup a filename holds, or None when it is not a backup."""
    for suffix, backup_type in _BACKUP_TYPES:
        if filename.endswith(suffix):
            return backup_type
    return None


def _created_at(
    filename: str, prefix: str, modification_time: Optional[int]
) -> datetime:
    """When a backup was taken: its filename's timestamp, else the file's mtime.

    A file with neither is dated now, which sorts it first.
    """
    try:
        return datetime.strptime(
            filename.replace(prefix, "").split(".")[0], _TIMESTAMP_FORMAT
        )
    except ValueError:
        if modification_time:
            return datetime.fromtimestamp(modification_time / 1000)
        return datetime.now()


def _stored_backup(entry: VolumeEntry, prefix: str) -> Optional[StoredBackup]:
    """The listing row for a volume entry, or None when it is not a backup."""
    filename = entry.get("name", "")
    if not filename.startswith(prefix) or entry.get("is_directory", False):
        return None
    backup_type = _backup_type(filename)
    if backup_type is None:
        return None
    return {
        "filename": filename,
        "path": entry.get("path"),
        # A listing can carry no size; report 0 rather than None, which the
        # backup pages divide into megabytes.
        "size": entry.get("file_size") or 0,
        "created_at": _created_at(filename, prefix, entry.get("modification_time")),
        "backup_type": backup_type,
    }


def _is_unsafe_filename(backup_filename: str) -> bool:
    """A name that could reach outside the volume directory."""
    return any(part in backup_filename for part in ("..", "/", "\\"))


class StoredBackups:
    """Listing, deleting and rotating the backup files in a volume."""

    volume_repo: DatabricksVolumeRepository

    async def list_backups(
        self, catalog: str, schema: str, volume_name: str, prefix: str = "kasal_backup_"
    ) -> List[StoredBackup]:
        """
        List all backup files in a Databricks volume.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            prefix: Filename prefix to filter backups

        Returns:
            List of backup file information, most recent first
        """
        try:
            list_result = await self.volume_repo.list_volume_contents(
                catalog=catalog, schema=schema, volume_name=volume_name
            )

            if not list_result["success"]:
                logger.warning(
                    "Failed to list volume contents: %s", list_result.get("error")
                )
                return []

            backups: List[StoredBackup] = []
            for entry in list_result.get("files", []):
                backup = _stored_backup(entry, prefix)
                if backup is not None:
                    backups.append(backup)

            backups.sort(key=lambda backup: backup["created_at"], reverse=True)
            return backups

        except Exception as e:
            logger.error("Error listing backups: %s", e, exc_info=True)
            return []

    async def delete_backup(
        self, catalog: str, schema: str, volume_name: str, backup_filename: str
    ) -> Dict[str, object]:
        """
        Delete a backup file from Databricks volume.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            backup_filename: Name of the backup file to delete

        Returns:
            Deletion result
        """
        try:
            if _is_unsafe_filename(backup_filename):
                return {"success": False, "error": "Invalid backup filename"}

            delete_result = await self.volume_repo.delete_volume_file(
                catalog=catalog,
                schema=schema,
                volume_name=volume_name,
                file_name=backup_filename,
            )

            if delete_result["success"]:
                logger.info("Deleted backup: %s", backup_filename)

            return delete_result

        except Exception as e:
            logger.error("Error deleting backup: %s", e, exc_info=True)
            return {"success": False, "error": str(e)}

    async def cleanup_old_backups(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        keep_count: int = 5,
        prefix: str = "kasal_backup_",
    ) -> Dict[str, object]:
        """
        Clean up old backup files in volume, keeping only the most recent ones.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            keep_count: Number of recent backups to keep
            prefix: Filename prefix to filter backups

        Returns:
            Cleanup result with list of deleted files
        """
        try:
            backups = await self.list_backups(catalog, schema, volume_name, prefix)

            if len(backups) <= keep_count:
                return {
                    "success": True,
                    "deleted": [],
                    "message": f"No cleanup needed, only {len(backups)} backups exist",
                }

            deleted: List[str] = []
            for backup in backups[keep_count:]:
                result = await self.delete_backup(
                    catalog=catalog,
                    schema=schema,
                    volume_name=volume_name,
                    backup_filename=backup["filename"],
                )
                if result["success"]:
                    deleted.append(backup["filename"])

            logger.info("Cleaned up %s old backups", len(deleted))

            return {
                "success": True,
                "deleted": deleted,
                "message": f"Deleted {len(deleted)} old backups",
            }

        except Exception as e:
            logger.error("Error cleaning up old backups: %s", e, exc_info=True)
            return {"success": False, "error": str(e)}
