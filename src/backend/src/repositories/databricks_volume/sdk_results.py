"""Turn what the Databricks SDK did into the result dict the repository returns.

Every volume operation answers with a plain dict: ``success`` plus either the
payload or an ``error``. Two private markers ask the repository to try again:

* ``_scope_error`` -- the OBO token lacks a scope, so retry with PAT/SPN. Only
  raised while an OBO attempt is in play (``retry_token`` is not None).
* ``_use_rest_api`` -- the SDK cannot do this here (a Databricks Apps network
  zone, or an SDK signature mismatch), so go through the Files REST API.

The functions below hold no ``except``: the repository catches the SDK's error
and hands it here to be classified.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Optional

from src.core.logger import LoggerManager
from src.repositories.databricks_volume.location import VolumeLocation
from src.utils.databricks_auth import is_scope_error

if TYPE_CHECKING:
    from databricks.sdk.service.files import DirectoryEntry

logger = LoggerManager.get_instance().system

#: The result of one volume operation, as returned to callers.
VolumeResult = dict[str, object]


def scope_retry(error: Exception, retry_token: Optional[str]) -> Optional[VolumeResult]:
    """The marker that sends an OBO attempt back round with PAT/SPN, else None.

    "invalid scope" is the Databricks Apps OBO token's wording, which
    ``is_scope_error`` does not cover.
    """
    if retry_token is None:
        return None
    message = str(error)
    if is_scope_error(error) or "invalid scope" in message.lower():
        return {"_scope_error": True, "error": message}
    return None


def _use_rest_api(message: str) -> VolumeResult:
    return {"_use_rest_api": True, "error": message}


def _is_network_zone(message: str, retry_token: Optional[str]) -> bool:
    """A Databricks Apps network-zone refusal, met on the PAT/SPN client."""
    return "network zone" in message.lower() and retry_token is None


def _is_not_found(message: str) -> bool:
    return "not found" in message.lower() or "404" in message


def _missing_parent(message: str, location: VolumeLocation) -> Optional[str]:
    """The user-facing error when the volume's catalog or schema is missing.

    Unity Catalog names are case-insensitive and its errors may quote them in
    either case, so both sides are compared lower-cased.
    """
    lowered = message.lower()
    if "does not exist" not in lowered:
        return None
    catalog, schema = location.catalog, location.schema
    cat, sch = catalog.lower(), schema.lower()
    if f"catalog '{cat}'" in lowered or f"catalog `{cat}`" in lowered:
        return (
            f"Catalog '{catalog}' does not exist. Please create it first in Databricks."
        )
    if f"schema '{sch}'" in lowered or f"schema `{cat}`.`{sch}`" in lowered:
        return (
            f"Schema '{catalog}.{schema}' does not exist. "
            "Please create it first in Databricks."
        )
    return None


def create_volume_failure(
    error: Exception, retry_token: Optional[str], location: VolumeLocation
) -> VolumeResult:
    """Result of a failed ``volumes.create``.

    "already exists" is the volume being there after all -- another backup
    created it between our read and our create -- so it is the same answer as
    finding it on the read.
    """
    marker = scope_retry(error, retry_token)
    if marker is not None:
        return marker
    message = str(error)
    if "already exists" in message.lower():
        logger.info("[VOLUME] Volume %s already exists", location.full_name)
        return {"success": True, "exists": True, "message": "Volume already exists"}
    missing = _missing_parent(message, location)
    if missing is not None:
        return {"success": False, "error": missing}
    logger.error("[VOLUME] Failed to create volume: %s", message)
    return {"success": False, "error": f"Failed to create volume: {message}"}


def upload_failure(error: Exception, retry_token: Optional[str]) -> VolumeResult:
    """Result of a failed ``files.upload``."""
    marker = scope_retry(error, retry_token)
    if marker is not None:
        return marker
    message = str(error)
    if _is_network_zone(message, retry_token):
        return _use_rest_api(message)
    # An SDK whose upload signature differs (databricks-sdk 0.71.0+).
    if "unexpected keyword argument 'content'" in message.lower():
        logger.warning("SDK API mismatch detected - falling back to REST API")
        return _use_rest_api(message)
    logger.error("Failed to upload file: %s", error)
    return {"success": False, "error": f"Upload failed: {message}"}


def download_failure(
    error: Exception, retry_token: Optional[str], volume_path: str
) -> VolumeResult:
    """Result of a failed ``files.download``."""
    marker = scope_retry(error, retry_token)
    if marker is not None:
        return marker
    message = str(error)
    if _is_network_zone(message, retry_token):
        return _use_rest_api(message)
    if _is_not_found(message):
        return {"success": False, "error": f"File not found: {volume_path}"}
    logger.error("Failed to download file: %s", error)
    return {"success": False, "error": f"Download failed: {message}"}


def list_failure(
    error: Exception, retry_token: Optional[str], full_path: str
) -> VolumeResult:
    """Result of a failed ``files.list_directory_contents``."""
    marker = scope_retry(error, retry_token)
    if marker is not None:
        return marker
    message = str(error)
    if _is_not_found(message):
        return {"success": False, "error": f"Volume or path not found: {full_path}"}
    logger.error("Failed to list volume contents: %s", error)
    return {"success": False, "error": f"List failed: {message}"}


def mkdir_failure(
    error: Exception, retry_token: Optional[str], full_path: str
) -> VolumeResult:
    """Result of a failed ``files.create_directory``; an existing one is success."""
    marker = scope_retry(error, retry_token)
    if marker is not None:
        return marker
    message = str(error)
    if "already exists" in message.lower():
        logger.info("Directory already exists: %s", full_path)
        return {"success": True, "path": full_path, "exists": True}
    logger.error("Failed to create directory: %s", error)
    return {"success": False, "error": f"Directory creation failed: {message}"}


def delete_failure(
    error: Exception, retry_token: Optional[str], volume_path: str
) -> VolumeResult:
    """Result of a failed ``files.delete``."""
    marker = scope_retry(error, retry_token)
    if marker is not None:
        return marker
    message = str(error)
    if _is_not_found(message):
        return {"success": False, "error": f"File not found: {volume_path}"}
    logger.error("Failed to delete file: %s", error)
    return {"success": False, "error": f"Deletion failed: {message}"}


def directory_entry(item: DirectoryEntry) -> VolumeResult:
    """One row of a volume listing.

    ``modification_time`` is the SDK's ``last_modified`` (milliseconds since the
    epoch). ``DirectoryEntry`` has never had a ``modification_time`` field, so
    reading that name alone left every listing without a timestamp.
    """
    return {
        "path": item.path,
        "name": (
            item.name if hasattr(item, "name") else (item.path or "").split("/")[-1]
        ),
        "is_directory": item.is_directory if hasattr(item, "is_directory") else False,
        "file_size": item.file_size if hasattr(item, "file_size") else None,
        "modification_time": _modification_time(item),
    }


def _modification_time(item: DirectoryEntry) -> object:
    last_modified = getattr(item, "last_modified", None)
    if last_modified is not None:
        return last_modified
    return getattr(item, "modification_time", None)
