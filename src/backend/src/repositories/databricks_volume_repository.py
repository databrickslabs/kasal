"""
Repository for interacting with Databricks Unity Catalog Volumes using WorkspaceClient.

The class lives here because callers and tests import it from this path and
patch ``get_workspace_client`` / ``get_workspace_client_with_fallback`` in this
module. The pure pieces it delegates to -- volume paths, and turning an SDK
error or listing entry into a result dict -- are in the ``databricks_volume``
package.

Every operation has the same shape: a blocking SDK call run on this
repository's executor, first with the OBO client and once more with PAT/SPN when
the OBO token lacks a scope (``_run_with_scope_fallback``). Upload and download
then fall back to the Files REST API when the SDK cannot be used. The broad
``except`` blocks stay in this module on purpose: each one is where a failed SDK
call is turned into a result for the caller.
"""

import asyncio
import contextlib
import enum
import io
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Dict, Optional, Union

from src.core.logger import LoggerManager
from src.repositories.databricks_volume.location import VolumeLocation
from src.repositories.databricks_volume.sdk_results import (
    VolumeResult,
    create_volume_failure,
    delete_failure,
    directory_entry,
    download_failure,
    list_failure,
    mkdir_failure,
    upload_failure,
)
from src.utils.databricks_auth import (
    get_workspace_client,
    get_workspace_client_with_fallback,
)
from src.utils.sensitive_data_utils import mask_sensitive_headers
from src.utils.telemetry import KasalProduct, get_user_agent_header

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

logger = LoggerManager.get_instance().system

#: A blocking SDK call: given a client and the OBO retry token (None once on
#: PAT/SPN), the operation's result. Run on the repository's executor.
VolumeOp = Callable[["WorkspaceClient", Optional[str]], VolumeResult]


@dataclass(frozen=True)
class _Operation:
    """How an operation names itself: its log tag and its auth operation name."""

    tag: str
    name: str


_CREATE_VOLUME = _Operation("VOLUME", "volume_create")
_UPLOAD = _Operation("UPLOAD", "volume_upload")
_DOWNLOAD = _Operation("DOWNLOAD", "volume_download")
_LIST = _Operation("LIST", "volume_list")
_MKDIR = _Operation("MKDIR", "volume_mkdir")
_DELETE = _Operation("DELETE", "volume_delete")


# --- the blocking SDK calls (run on the executor) ------------------------------


def _volume_exists(client: "WorkspaceClient", full_name: str) -> bool:
    """Whether the volume can be read; a failed read means "go and create it"."""
    try:
        volume = client.volumes.read(full_name)
    except Exception as e:
        logger.debug(f"[VOLUME] Volume check returned: {e}")
        return False
    return bool(volume)


def _create_managed_volume(client: "WorkspaceClient", location: VolumeLocation) -> None:
    from databricks.sdk.service.catalog import VolumeType

    full_name = location.full_name
    logger.info("[VOLUME] Creating volume %s", full_name)
    try:
        client.volumes.create(
            catalog_name=location.catalog,
            schema_name=location.schema,
            name=location.volume_name,
            volume_type=VolumeType.MANAGED,
            comment="Created by Kasal for database backups",
        )
    except Exception as create_error:
        logger.error(f"[VOLUME] Failed to create volume: {str(create_error)}")
        raise
    logger.info("[VOLUME] Successfully created volume %s", full_name)


def _create_volume_sync(
    location: VolumeLocation, client: "WorkspaceClient", retry_token: Optional[str]
) -> VolumeResult:
    full_name = location.full_name
    if _volume_exists(client, full_name):
        logger.info("[VOLUME] Volume %s already exists", full_name)
        return {"success": True, "exists": True, "message": "Volume already exists"}
    try:
        _create_managed_volume(client, location)
    except Exception as e:
        return create_volume_failure(e, retry_token, location)
    return {
        "success": True,
        "created": True,
        "message": f"Volume {full_name} created successfully",
    }


def _upload_sync(
    volume_path: str,
    file_name: str,
    file_content: bytes,
    client: "WorkspaceClient",
    retry_token: Optional[str],
) -> VolumeResult:
    try:
        logger.info("Uploading file %s: size=%s bytes", file_name, len(file_content))
        # The Files API takes a file-like object, not bytes.
        content_stream = (
            io.BytesIO(file_content)
            if isinstance(file_content, bytes)
            else file_content
        )
        client.files.upload(
            file_path=volume_path, contents=content_stream, overwrite=True
        )
    except Exception as e:
        return upload_failure(e, retry_token)
    logger.info("Successfully uploaded file to %s", volume_path)
    return {"success": True, "path": volume_path, "size": len(file_content)}


def _download_sync(
    volume_path: str, client: "WorkspaceClient", retry_token: Optional[str]
) -> VolumeResult:
    try:
        resp = client.files.download(volume_path)
        content = _to_bytes(resp)
    except Exception as e:
        return download_failure(e, retry_token, volume_path)
    if content is None:
        unexpected = RuntimeError(
            "Unexpected download response type; no bytes available "
            f"(type={type(resp).__name__})"
        )
        return download_failure(unexpected, retry_token, volume_path)
    size = len(content)
    logger.info(
        "Successfully downloaded file from %s, size: %s bytes", volume_path, size
    )
    return {"success": True, "path": volume_path, "content": content, "size": size}


def _list_sync(
    full_path: str, client: "WorkspaceClient", retry_token: Optional[str]
) -> VolumeResult:
    try:
        files = [
            directory_entry(item)
            for item in client.files.list_directory_contents(full_path)
        ]
    except Exception as e:
        return list_failure(e, retry_token, full_path)
    logger.info("Successfully listed %s items in %s", len(files), full_path)
    return {"success": True, "path": full_path, "files": files}


def _mkdir_sync(
    full_path: str, client: "WorkspaceClient", retry_token: Optional[str]
) -> VolumeResult:
    try:
        client.files.create_directory(full_path)
    except Exception as e:
        return mkdir_failure(e, retry_token, full_path)
    logger.info("Successfully created directory: %s", full_path)
    return {"success": True, "path": full_path}


def _delete_sync(
    volume_path: str, client: "WorkspaceClient", retry_token: Optional[str]
) -> VolumeResult:
    try:
        client.files.delete(volume_path)
    except Exception as e:
        return delete_failure(e, retry_token, volume_path)
    logger.info("Successfully deleted file: %s", volume_path)
    return {"success": True, "path": volume_path}


# --- normalising a download response to bytes ----------------------------------


class _Skip(enum.Enum):
    """A ``_to_bytes`` strategy's answer for "not my shape, try the next one"."""

    NEXT = enum.auto()


_BytesOutcome = Union[bytes, None, _Skip]


def _to_bytes(obj: object) -> Optional[bytes]:
    """The bytes behind whatever ``files.download`` returned, or None.

    The SDK may hand back raw bytes, a DownloadResponse (``.contents``), a
    file-like or streaming object, or an iterable of chunks. The first strategy
    that recognises the shape answers, even when its answer is None.
    """
    if obj is None:
        return None
    if isinstance(obj, (bytes, bytearray)):
        return bytes(obj)
    for strategy in _BYTES_STRATEGIES:
        outcome = strategy(obj)
        if outcome is not _Skip.NEXT:
            return outcome
    return None


def _from_contents(obj: object) -> _BytesOutcome:
    """The common DownloadResponse: the payload is behind ``.contents``."""
    if not hasattr(obj, "contents"):
        return _Skip.NEXT
    return _to_bytes(obj.contents)


def _from_read(obj: object) -> _BytesOutcome:
    """A file-like object; a read that fails leaves the next strategy to try."""
    if hasattr(obj, "read"):
        with contextlib.suppress(Exception):
            return _to_bytes(obj.read())
    return _Skip.NEXT


def _from_iter_bytes(obj: object) -> _BytesOutcome:
    """A streaming response."""
    if hasattr(obj, "iter_bytes"):
        with contextlib.suppress(Exception):
            return b"".join(obj.iter_bytes())
    return _Skip.NEXT


def _chunk_bytes(chunk: object) -> Optional[bytes]:
    if isinstance(chunk, (bytes, bytearray)):
        return bytes(chunk)
    if hasattr(chunk, "read"):
        return _to_bytes(chunk) or None
    return None


def _from_chunks(obj: object) -> _BytesOutcome:
    """A generic iterable of chunks; one that yields no bytes is not a match."""
    if not isinstance(obj, Iterable):
        return _Skip.NEXT
    try:
        chunks = [chunk for chunk in map(_chunk_bytes, obj) if chunk is not None]
    except TypeError:
        return _Skip.NEXT
    return b"".join(chunks) if chunks else _Skip.NEXT


def _from_data(obj: object) -> _BytesOutcome:
    """The last resort: a ``.data`` attribute holding bytes."""
    possible = getattr(obj, "data", None)
    return bytes(possible) if isinstance(possible, (bytes, bytearray)) else None


_BYTES_STRATEGIES: tuple[Callable[[object], _BytesOutcome], ...] = (
    _from_contents,
    _from_read,
    _from_iter_bytes,
    _from_chunks,
    _from_data,
)


def _upload_may_proceed(volume_result: Mapping[str, object]) -> bool:
    """Whether an upload goes ahead after the volume check.

    A check that failed on permissions or scopes does not stop it: the volume
    may well exist, we just may not read or create it. Any other failure (a
    missing catalog or schema) does.
    """
    if volume_result["success"]:
        return True
    error_msg = str(volume_result.get("error", ""))
    lowered = error_msg.lower()
    if not any(word in lowered for word in ("scope", "permission", "forbidden")):
        return False
    logger.warning(
        "[UPLOAD] Cannot verify volume exists due to permissions, "
        "attempting upload anyway: %s",
        error_msg,
    )
    return True


class DatabricksVolumeRepository:
    """Repository for Databricks Unity Catalog Volume operations using WorkspaceClient."""

    def __init__(
        self, user_token: Optional[str] = None, group_id: Optional[str] = None
    ):
        """Initialize the repository with Databricks authentication.

        Args:
            user_token: Optional user access token for OBO authentication
            group_id: Optional group ID for PAT token lookup (multi-tenant isolation)
        """
        self._workspace_client: Optional["WorkspaceClient"] = None
        self._user_token = user_token
        self._group_id = group_id
        self._executor = ThreadPoolExecutor(max_workers=1)

        # Log what authentication method will be used
        if user_token:
            logger.info(
                f"DatabricksVolumeRepository: Initialized with user token (length: {len(user_token)})"
            )
        else:
            logger.warning(
                "DatabricksVolumeRepository: No user token provided, will use fallback authentication"
            )

        if group_id:
            logger.info(f"DatabricksVolumeRepository: Group ID set to: {group_id}")

    async def _get_client_with_group_context(
        self, user_token: Optional[str] = None, operation_name: str = "operation"
    ) -> tuple[Optional["WorkspaceClient"], Optional[str]]:
        """
        Get workspace client with group context set for PAT lookup.

        Args:
            user_token: Optional user token for OBO
            operation_name: Operation name for logging

        Returns:
            Tuple of (client, retry_token)
        """
        # If we have a group_id, temporarily set UserContext for PAT lookup
        if self._group_id:
            from src.utils.user_context import GroupContext, UserContext

            # Create minimal GroupContext for PAT lookup
            group_context = GroupContext(
                group_ids=[self._group_id], group_email=None, access_token=user_token
            )

            # Set context before auth
            UserContext.set_group_context(group_context)
            logger.debug(
                f"[{operation_name}] Set UserContext with group_id={self._group_id}"
            )

        # Now call the standard auth function
        return await get_workspace_client_with_fallback(
            user_token=user_token, operation_name=operation_name
        )

    async def _ensure_client(self) -> bool:
        """Ensure we have a WorkspaceClient instance using centralized authentication."""
        if self._workspace_client:
            return True

        try:
            logger.info(
                f"DatabricksVolumeRepository._ensure_client: Creating WorkspaceClient with user_token={bool(self._user_token)}"
            )

            # Use centralized authentication from databricks_auth module
            # Unified priority: OBO (user_token) → SPN → PAT
            self._workspace_client = await get_workspace_client(self._user_token)

            if self._workspace_client:
                logger.info(
                    "Successfully created WorkspaceClient using centralized authentication"
                )
                return True
            else:
                logger.error(
                    "Failed to create WorkspaceClient using centralized authentication"
                )
                return False

        except Exception as e:
            logger.error(f"Error ensuring WorkspaceClient: {e}")
            return False

    async def _call_sdk(
        self, op: VolumeOp, client: "WorkspaceClient", retry_token: Optional[str]
    ) -> VolumeResult:
        """Run one blocking SDK call on this repository's executor."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            self._executor, partial(op, client, retry_token)
        )

    async def _run_with_scope_fallback(
        self, operation: _Operation, op: VolumeOp, user_token: Optional[str]
    ) -> VolumeResult:
        """Run ``op`` with the OBO client, and once more with PAT/SPN if OBO lacks scopes.

        The retry passes ``user_token=None`` (skip OBO) and no retry token, so it
        is never retried again.
        """
        client, retry_token = await self._get_client_with_group_context(
            user_token=user_token, operation_name=operation.name
        )
        if not client:
            return {"success": False, "error": "Failed to create Databricks client"}

        result = await self._call_sdk(op, client, retry_token)
        if not (result.get("_scope_error") and retry_token is not None):
            return result

        logger.warning(
            "[%s] OBO token lacks required scopes: %s",
            operation.tag,
            result.get("error"),
        )
        logger.info(
            "[%s] Retrying with PAT/SPN authentication (skipping OBO)", operation.tag
        )
        client_pat, _ = await self._get_client_with_group_context(
            user_token=None, operation_name=f"{operation.name}_retry"
        )
        if not client_pat:
            return {
                "success": False,
                "error": "Failed to create Databricks client with PAT fallback",
            }
        return await self._call_sdk(op, client_pat, None)

    async def create_volume_if_not_exists(
        self, catalog: str, schema: str, volume_name: str
    ) -> Dict[str, Any]:
        """
        Create a Unity Catalog volume if it doesn't exist.
        Automatically falls back to PAT if OBO token lacks required scopes.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name

        Returns:
            Creation result
        """
        location = VolumeLocation(catalog, schema, volume_name)
        try:
            return await self._run_with_scope_fallback(
                _CREATE_VOLUME,
                partial(_create_volume_sync, location),
                self._user_token,
            )
        except Exception as e:
            logger.error(f"[VOLUME] Error creating volume: {e}")
            return {"success": False, "error": str(e)}

    async def _upload_via_rest_api(
        self, file_path: str, file_content: bytes
    ) -> Dict[str, Any]:
        """
        Upload file using Databricks Files REST API directly.
        This is a fallback for when SDK upload fails due to network zone errors in Databricks Apps.

        Uses the simple PUT method to upload directly to the file path.

        Args:
            file_path: Full volume path (e.g., /Volumes/catalog/schema/volume/file.db)
            file_content: File content as bytes

        Returns:
            Upload result dictionary
        """
        import aiohttp

        try:
            # Get authentication context
            from src.utils.databricks_auth import get_auth_context

            auth = await get_auth_context(user_token=None)  # Force PAT/SPN

            if not auth:
                return {
                    "success": False,
                    "error": "Failed to get authentication for REST API upload",
                }

            workspace_url = auth.workspace_url
            token = auth.token

            logger.info(
                f"[REST API] Uploading file via Databricks Files API: {file_path}"
            )
            logger.info(
                f"[REST API] File size: {len(file_content)} bytes, Auth method: {auth.auth_method}"
            )

            # For Unity Catalog volumes, use simple PUT to /api/2.0/fs/files{path}?overwrite=true
            # The path should start with /Volumes/
            # See: https://docs.databricks.com/aws/en/volumes/volume-files
            upload_url = f"{workspace_url}/api/2.0/fs/files{file_path}?overwrite=true"

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/octet-stream",
                **get_user_agent_header(KasalProduct.VOLUME),
            }

            logger.info(f"[REST API] PUT {upload_url}")

            async with aiohttp.ClientSession() as session:
                async with session.put(
                    upload_url, data=file_content, headers=headers
                ) as response:
                    logger.info(f"[REST API] Response status: {response.status}")
                    logger.info(
                        f"[REST API] Response headers: {dict(response.headers)}"
                    )

                    # 200 OK, 201 Created, 204 No Content are all success statuses
                    if response.status not in [200, 201, 204]:
                        error_text = await response.text()
                        logger.error(
                            f"[REST API] Upload failed with status {response.status}"
                        )
                        logger.error(f"[REST API] Error response: {error_text}")
                        logger.error(f"[REST API] Request URL: {upload_url}")
                        logger.error(
                            f"[REST API] Request headers: {mask_sensitive_headers(headers)}"
                        )
                        return {
                            "success": False,
                            "error": f"REST API upload failed (status {response.status}): {error_text if error_text else 'No error message returned'}",
                        }

                    # Status 204 means success but no content in response
                    if response.status == 204:
                        logger.info(
                            f"[REST API] ✓ File uploaded successfully to {file_path} (204 No Content)"
                        )
                    else:
                        response_text = await response.text()
                        logger.info(
                            f"[REST API] ✓ File uploaded successfully to {file_path}"
                        )
                        logger.info(f"[REST API] Response: {response_text}")

                    return {
                        "success": True,
                        "path": file_path,
                        "size": len(file_content),
                    }

        except Exception as e:
            logger.error(f"[REST API] Upload exception: {e}", exc_info=True)
            return {"success": False, "error": f"REST API upload exception: {str(e)}"}

    async def _download_via_rest_api(self, file_path: str) -> Dict[str, Any]:
        """
        Download file using Databricks Files REST API directly.
        This is a fallback for when SDK download fails due to network zone errors in Databricks Apps.

        Uses the simple GET method to download directly from the file path.

        Args:
            file_path: Full volume path (e.g., /Volumes/catalog/schema/volume/file.db)

        Returns:
            Download result dictionary with file content
        """
        import aiohttp

        try:
            # Get authentication context
            from src.utils.databricks_auth import get_auth_context

            auth = await get_auth_context(user_token=None)  # Force PAT/SPN

            if not auth:
                return {
                    "success": False,
                    "error": "Failed to get authentication for REST API download",
                }

            workspace_url = auth.workspace_url
            token = auth.token

            logger.info(
                f"[REST API] Downloading file via Databricks Files API: {file_path}"
            )
            logger.info(f"[REST API] Auth method: {auth.auth_method}")

            # For Unity Catalog volumes, use simple GET from /api/2.0/fs/files{path}
            download_url = f"{workspace_url}/api/2.0/fs/files{file_path}"

            headers = {
                "Authorization": f"Bearer {token}",
                **get_user_agent_header(KasalProduct.VOLUME),
            }

            logger.info(f"[REST API] GET {download_url}")

            async with aiohttp.ClientSession() as session:
                async with session.get(download_url, headers=headers) as response:
                    if response.status != 200:
                        error_text = await response.text()
                        logger.error(
                            f"[REST API] Download failed with status {response.status}: {error_text}"
                        )

                        if response.status == 404:
                            return {
                                "success": False,
                                "error": f"File not found: {file_path}",
                            }

                        return {
                            "success": False,
                            "error": f"REST API download failed (status {response.status}): {error_text if error_text else 'No error message returned'}",
                        }

                    # Read the file content as bytes
                    content = await response.read()
                    logger.info(
                        f"[REST API] ✓ File downloaded successfully from {file_path}"
                    )
                    logger.info(f"[REST API] Downloaded {len(content)} bytes")

                    return {
                        "success": True,
                        "path": file_path,
                        "content": content,
                        "size": len(content),
                    }

        except Exception as e:
            logger.error(f"[REST API] Download exception: {e}", exc_info=True)
            return {"success": False, "error": f"REST API download exception: {str(e)}"}

    async def upload_file_to_volume(
        self,
        catalog: str,
        schema: str,
        volume_name: str,
        file_name: str,
        file_content: bytes,
        user_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Upload a file to a Unity Catalog volume using WorkspaceClient.
        Creates the volume if it doesn't exist.
        Automatically falls back to PAT if OBO token lacks required scopes.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            file_name: Name of the file to upload
            file_content: Content of the file as bytes
            user_token: Optional user token for OBO authentication (overrides instance token)

        Returns:
            Upload result
        """
        try:
            # Use provided user_token if available, otherwise fall back to instance token
            effective_token = user_token if user_token is not None else self._user_token

            # Try to ensure volume exists first, but continue even if this fails
            # (volume might already exist but we lack permission to check/create)
            volume_result = await self.create_volume_if_not_exists(
                catalog, schema, volume_name
            )
            if not _upload_may_proceed(volume_result):
                return volume_result

            volume_path = VolumeLocation(catalog, schema, volume_name).file_path(
                file_name
            )
            result = await self._run_with_scope_fallback(
                _UPLOAD,
                partial(_upload_sync, volume_path, file_name, file_content),
                effective_token,
            )
            if result.get("_use_rest_api"):
                logger.warning(
                    "[UPLOAD] Network zone error with SDK: %s", result.get("error")
                )
                logger.info(
                    "[UPLOAD] Falling back to REST API for Databricks Apps compatibility"
                )
                result = await self._upload_via_rest_api(volume_path, file_content)
            return result

        except Exception as e:
            logger.error(f"Error uploading file to volume: {e}")
            return {"success": False, "error": str(e)}

    async def download_file_from_volume(
        self, catalog: str, schema: str, volume_name: str, file_name: str
    ) -> Dict[str, Any]:
        """
        Download a file from a Unity Catalog volume using WorkspaceClient.
        Automatically falls back to PAT if OBO token lacks required scopes.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            file_name: Name of the file to download

        Returns:
            Download result with file content
        """
        volume_path = VolumeLocation(catalog, schema, volume_name).file_path(file_name)
        try:
            result = await self._run_with_scope_fallback(
                _DOWNLOAD, partial(_download_sync, volume_path), self._user_token
            )
            if result.get("_use_rest_api"):
                logger.warning(
                    "[DOWNLOAD] Network zone error with SDK: %s", result.get("error")
                )
                logger.info(
                    "[DOWNLOAD] Falling back to REST API for Databricks Apps compatibility"
                )
                result = await self._download_via_rest_api(volume_path)
            return result

        except Exception as e:
            logger.error(f"Error downloading file from volume: {e}")
            return {"success": False, "error": str(e)}

    async def list_volume_contents(
        self, catalog: str, schema: str, volume_name: str, path: str = ""
    ) -> Dict[str, Any]:
        """
        List contents of a Unity Catalog volume directory.
        Automatically falls back to PAT if OBO token lacks required scopes.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            path: Optional path within the volume

        Returns:
            List of files and directories
        """
        full_path = VolumeLocation(catalog, schema, volume_name).subpath(path)
        try:
            return await self._run_with_scope_fallback(
                _LIST, partial(_list_sync, full_path), self._user_token
            )
        except Exception as e:
            logger.error(f"Error listing volume contents: {e}")
            return {"success": False, "error": str(e)}

    async def create_volume_directory(
        self, catalog: str, schema: str, volume_name: str, directory_path: str = ""
    ) -> Dict[str, Any]:
        """
        Create a directory in a Unity Catalog volume.
        Automatically falls back to PAT if OBO token lacks required scopes.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            directory_path: Path for the new directory

        Returns:
            Creation result
        """
        full_path = VolumeLocation(catalog, schema, volume_name).subpath(directory_path)
        try:
            return await self._run_with_scope_fallback(
                _MKDIR, partial(_mkdir_sync, full_path), self._user_token
            )
        except Exception as e:
            logger.error(f"Error creating volume directory: {e}")
            return {"success": False, "error": str(e)}

    async def delete_volume_file(
        self, catalog: str, schema: str, volume_name: str, file_name: str
    ) -> Dict[str, Any]:
        """
        Delete a file from a Unity Catalog volume.
        Automatically falls back to PAT if OBO token lacks required scopes.

        Args:
            catalog: Unity Catalog name
            schema: Schema name
            volume_name: Volume name
            file_name: Name of the file to delete

        Returns:
            Deletion result
        """
        volume_path = VolumeLocation(catalog, schema, volume_name).file_path(file_name)
        try:
            return await self._run_with_scope_fallback(
                _DELETE, partial(_delete_sync, volume_path), self._user_token
            )
        except Exception as e:
            logger.error(f"Error deleting file from volume: {e}")
            return {"success": False, "error": str(e)}
