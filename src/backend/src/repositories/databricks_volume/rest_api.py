"""The Files REST API fallback for volume uploads and downloads.

``DatabricksVolumeRepository`` inherits these. It calls them when the SDK cannot
reach the volume from where Kasal runs (a Databricks Apps network zone) and the
SDK call answered with the ``_use_rest_api`` marker. Both go through PAT/SPN:
the fallback is only reached after the OBO attempt.

Each method turns any failure into ``success: False`` and logs it with its
traceback, so the caller always gets a result to report.
"""

from typing import Dict

from src.core.logger import LoggerManager
from src.repositories.databricks_volume.sdk_results import VolumeResult
from src.utils.sensitive_data_utils import mask_sensitive_headers
from src.utils.telemetry import KasalProduct, get_user_agent_header

logger = LoggerManager.get_instance().system

# 200 OK, 201 Created and 204 No Content all mean the file is there.
_UPLOAD_OK = (200, 201, 204)
_NO_MESSAGE = "No error message returned"


def _headers(token: str, *, content_type: bool) -> Dict[str, str]:
    """Bearer auth and Kasal's user agent, plus the binary content type for PUT."""
    headers = {"Authorization": f"Bearer {token}"}
    if content_type:
        headers["Content-Type"] = "application/octet-stream"
    headers.update(get_user_agent_header(KasalProduct.VOLUME))
    return headers


class FilesRestFallback:
    """Upload and download through ``/api/2.0/fs/files`` instead of the SDK."""

    async def _upload_via_rest_api(
        self, file_path: str, file_content: bytes
    ) -> VolumeResult:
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
            from src.utils.databricks_auth import get_auth_context

            auth = await get_auth_context(user_token=None)  # Force PAT/SPN

            if not auth:
                return {
                    "success": False,
                    "error": "Failed to get authentication for REST API upload",
                }

            logger.info(
                "[REST API] Uploading file via Databricks Files API: %s", file_path
            )
            logger.info(
                "[REST API] File size: %s bytes, Auth method: %s",
                len(file_content),
                auth.auth_method,
            )

            # A Unity Catalog volume file is written with one PUT to
            # /api/2.0/fs/files{path}; the path starts with /Volumes/.
            upload_url = (
                f"{auth.workspace_url}/api/2.0/fs/files{file_path}?overwrite=true"
            )
            headers = _headers(auth.token, content_type=True)

            logger.info("[REST API] PUT %s", upload_url)

            async with aiohttp.ClientSession() as session:
                async with session.put(
                    upload_url, data=file_content, headers=headers
                ) as response:
                    logger.info("[REST API] Response status: %s", response.status)
                    logger.info(
                        "[REST API] Response headers: %s",
                        mask_sensitive_headers(dict(response.headers)),
                    )

                    if response.status not in _UPLOAD_OK:
                        error_text = await response.text()
                        logger.error(
                            "[REST API] Upload failed with status %s", response.status
                        )
                        logger.error("[REST API] Error response: %s", error_text)
                        logger.error("[REST API] Request URL: %s", upload_url)
                        logger.error(
                            "[REST API] Request headers: %s",
                            mask_sensitive_headers(headers),
                        )
                        return {
                            "success": False,
                            "error": (
                                f"REST API upload failed (status {response.status}): "
                                f"{error_text if error_text else _NO_MESSAGE}"
                            ),
                        }

                    if response.status == 204:
                        logger.info(
                            "[REST API] ✓ File uploaded successfully to %s "
                            "(204 No Content)",
                            file_path,
                        )
                    else:
                        response_text = await response.text()
                        logger.info(
                            "[REST API] ✓ File uploaded successfully to %s", file_path
                        )
                        logger.info("[REST API] Response: %s", response_text)

                    return {
                        "success": True,
                        "path": file_path,
                        "size": len(file_content),
                    }

        except Exception as e:
            logger.error("[REST API] Upload exception: %s", e, exc_info=True)
            return {"success": False, "error": f"REST API upload exception: {str(e)}"}

    async def _download_via_rest_api(self, file_path: str) -> VolumeResult:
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
            from src.utils.databricks_auth import get_auth_context

            auth = await get_auth_context(user_token=None)  # Force PAT/SPN

            if not auth:
                return {
                    "success": False,
                    "error": "Failed to get authentication for REST API download",
                }

            logger.info(
                "[REST API] Downloading file via Databricks Files API: %s", file_path
            )
            logger.info("[REST API] Auth method: %s", auth.auth_method)

            # A Unity Catalog volume file is read with one GET from
            # /api/2.0/fs/files{path}.
            download_url = f"{auth.workspace_url}/api/2.0/fs/files{file_path}"
            headers = _headers(auth.token, content_type=False)

            logger.info("[REST API] GET %s", download_url)

            async with aiohttp.ClientSession() as session:
                async with session.get(download_url, headers=headers) as response:
                    if response.status != 200:
                        error_text = await response.text()
                        logger.error(
                            "[REST API] Download failed with status %s: %s",
                            response.status,
                            error_text,
                        )

                        if response.status == 404:
                            return {
                                "success": False,
                                "error": f"File not found: {file_path}",
                            }

                        return {
                            "success": False,
                            "error": (
                                f"REST API download failed (status {response.status}): "
                                f"{error_text if error_text else _NO_MESSAGE}"
                            ),
                        }

                    content = await response.read()
                    logger.info(
                        "[REST API] ✓ File downloaded successfully from %s", file_path
                    )
                    logger.info("[REST API] Downloaded %s bytes", len(content))

                    return {
                        "success": True,
                        "path": file_path,
                        "content": content,
                        "size": len(content),
                    }

        except Exception as e:
            logger.error("[REST API] Download exception: %s", e, exc_info=True)
            return {"success": False, "error": f"REST API download exception: {str(e)}"}
