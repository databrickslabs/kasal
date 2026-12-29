"""DatabricksService.check_databricks_connection."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from .support import make_service, make_service_and_config


class TestCheckDatabricksConnection:
    """Tests for check_databricks_connection method."""

    @pytest.mark.asyncio
    async def test_no_config(self):
        """Lines 309-314: No config returns error."""
        service = make_service()
        service.repository.get_active_config = AsyncMock(return_value=None)

        result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "not found" in result["message"]

    @pytest.mark.asyncio
    async def test_disabled_config(self):
        """Lines 316-321: Disabled config returns disabled status."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = False
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.check_databricks_connection()

        assert result["status"] == "disabled"
        assert result["connected"] is False
        assert "disabled" in result["message"]

    @pytest.mark.asyncio
    async def test_missing_required_fields(self):
        """Lines 328-338: Missing required fields returns error with field names."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = True
        mock_config.warehouse_id = ""
        mock_config.catalog = ""
        mock_config.schema = "default"
        mock_config.workspace_url = "https://example.com"
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "warehouse_id" in result["message"]
        assert "catalog" in result["message"]

    @pytest.mark.asyncio
    async def test_no_workspace_url_and_no_env(self):
        """Lines 344-351: No workspace_url and no DATABRICKS_HOST env returns error."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = True
        mock_config.warehouse_id = "wh1"
        mock_config.catalog = "main"
        mock_config.schema = "default"
        mock_config.workspace_url = ""
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        with patch.dict(os.environ, {}, clear=True):
            # Ensure DATABRICKS_HOST is not set
            os.environ.pop("DATABRICKS_HOST", None)
            result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "workspace_url not configured" in result["message"]

    @pytest.mark.asyncio
    async def test_url_without_https_prefix(self):
        """Line 353: URL without https:// gets the prefix added."""
        service, mock_config = make_service_and_config()
        mock_config.workspace_url = "example.com"

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_client.get.return_value = mock_response

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "success"
        assert result["config"]["workspace_url"] == "https://example.com"

    @pytest.mark.asyncio
    async def test_url_with_trailing_slash(self):
        """Line 355: Trailing slash is removed from workspace URL."""
        service, mock_config = make_service_and_config()
        mock_config.workspace_url = "https://example.com/"

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_client.get.return_value = mock_response

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "success"
        assert result["config"]["workspace_url"] == "https://example.com"

    @pytest.mark.asyncio
    async def test_auth_returns_none(self):
        """Lines 366-371: get_auth_context returns None."""
        service, _ = make_service_and_config()

        with patch(
            "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = None

            result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "No authentication credentials" in result["message"]

    @pytest.mark.asyncio
    async def test_auth_exception(self):
        """Lines 375-381: get_auth_context raises exception."""
        service, _ = make_service_and_config()

        with patch(
            "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.side_effect = RuntimeError("auth boom")

            result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Authentication error" in result["message"]

    @pytest.mark.asyncio
    async def test_no_headers_from_auth(self):
        """Lines 383-388: Auth context returns empty/None headers."""
        service, _ = make_service_and_config()

        with patch(
            "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth_ctx = MagicMock()
            mock_auth_ctx.workspace_url = "https://example.com"
            mock_auth_ctx.get_headers.return_value = {}
            mock_auth.return_value = mock_auth_ctx

            result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "No authentication credentials" in result["message"]

    @pytest.mark.asyncio
    async def test_success_response(self):
        """Lines 394-405: HTTP 200 returns success with config details."""
        service, mock_config = make_service_and_config()

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_client.get.return_value = mock_response

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "success"
        assert result["connected"] is True
        assert result["config"]["workspace_url"] == "https://example.com"

    @pytest.mark.asyncio
    async def test_unauthorized_response(self):
        """Lines 406-411: HTTP 401 returns authentication failed error."""
        service, _ = make_service_and_config()

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 401
        mock_client.get.return_value = mock_response

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Authentication failed" in result["message"]

    @pytest.mark.asyncio
    async def test_forbidden_response(self):
        """Lines 412-417: HTTP 403 returns access forbidden error."""
        service, _ = make_service_and_config()

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_client.get.return_value = mock_response

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Access forbidden" in result["message"]

    @pytest.mark.asyncio
    async def test_other_error_response(self):
        """Lines 418-423: Other HTTP status codes return status-specific error."""
        service, _ = make_service_and_config()

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"
        mock_client.get.return_value = mock_response

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Connection failed with status 500" in result["message"]

    @pytest.mark.asyncio
    async def test_connect_error(self):
        """Lines 425-430: httpx.ConnectError returns connection failure."""
        service, _ = make_service_and_config()

        mock_client = AsyncMock()
        mock_client.get.side_effect = httpx.ConnectError("fail")

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Failed to connect" in result["message"]

    @pytest.mark.asyncio
    async def test_timeout_error(self):
        """Lines 431-435: httpx.TimeoutException returns timeout error."""
        service, _ = make_service_and_config()

        mock_client = AsyncMock()
        mock_client.get.side_effect = httpx.TimeoutException("timeout")

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Connection timeout" in result["message"]

    @pytest.mark.asyncio
    async def test_general_exception(self):
        """Lines 437-442: General exception during connection test."""
        service, _ = make_service_and_config()

        mock_client = AsyncMock()
        mock_client.get.side_effect = RuntimeError("unexpected failure")

        with patch(
            "src.services.databricks.workspace.service.httpx.AsyncClient"
        ) as MockAsyncClient:
            MockAsyncClient.return_value.__aenter__ = AsyncMock(
                return_value=mock_client
            )
            MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
            ) as mock_auth:
                mock_auth_ctx = MagicMock()
                mock_auth_ctx.workspace_url = "https://example.com"
                mock_auth_ctx.get_headers.return_value = {
                    "Authorization": "Bearer test-token"
                }
                mock_auth.return_value = mock_auth_ctx

                result = await service.check_databricks_connection()

        assert result["status"] == "error"
        assert result["connected"] is False
        assert "Connection test failed" in result["message"]

    @pytest.mark.asyncio
    async def test_workspace_url_from_env_fallback(self):
        """Line 344: Falls back to DATABRICKS_HOST env var when config has no workspace_url."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = True
        mock_config.warehouse_id = "wh1"
        mock_config.catalog = "main"
        mock_config.schema = "default"
        mock_config.workspace_url = ""
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_client.get.return_value = mock_response

        with patch.dict(
            os.environ, {"DATABRICKS_HOST": "https://env-host.example.com"}
        ):
            with patch(
                "src.services.databricks.workspace.service.httpx.AsyncClient"
            ) as MockAsyncClient:
                MockAsyncClient.return_value.__aenter__ = AsyncMock(
                    return_value=mock_client
                )
                MockAsyncClient.return_value.__aexit__ = AsyncMock(return_value=False)

                with patch(
                    "src.utils.databricks_auth.get_auth_context", new_callable=AsyncMock
                ) as mock_auth:
                    mock_auth_ctx = MagicMock()
                    mock_auth_ctx.workspace_url = "https://env-host.example.com"
                    mock_auth_ctx.get_headers.return_value = {
                        "Authorization": "Bearer test"
                    }
                    mock_auth.return_value = mock_auth_ctx

                    result = await service.check_databricks_connection()

        assert result["status"] == "success"
        assert result["config"]["workspace_url"] == "https://env-host.example.com"
