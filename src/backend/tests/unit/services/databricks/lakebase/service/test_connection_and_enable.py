"""LakebaseService.test_connection, get_workspace_info and enable_lakebase."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .instance_support import make_service


class TestTestConnection:

    @pytest.mark.asyncio
    async def test_not_available_returns_failure(self):
        """LAKEBASE_AVAILABLE=False: the internal NotImplementedError is caught,
        returns success=False dict."""
        svc = make_service()
        with patch(
            "src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", False
        ):
            # test_connection catches the error and returns dict
            result = await svc.test_connection("inst")
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_instance_not_ready_returns_failure(self):
        """Non-ready instance state returns success=False dict."""
        svc = make_service()
        svc.get_instance = AsyncMock(return_value={"state": "CREATING", "name": "inst"})
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.test_connection("inst")
        assert result["success"] is False
        assert "CREATING" in result["error"]

    @pytest.mark.asyncio
    async def test_missing_postgres_scope_returns_error_code(self):
        svc = make_service()
        svc.get_instance = AsyncMock(
            return_value={
                "state": "READY",
                "name": "inst",
                "read_write_dns": "h.example.com",
            }
        )
        svc.connection_service.generate_credentials = AsyncMock(
            side_effect=Exception("Required scopes: postgres not present")
        )
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.test_connection("inst")
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_no_endpoint_returns_failure(self):
        """No endpoint returns success=False dict."""
        svc = make_service()
        svc.get_instance = AsyncMock(
            return_value={"state": "READY", "name": "inst", "read_write_dns": None}
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.test_connection("inst")
        assert result["success"] is False
        assert "endpoint" in result["error"].lower()

    @pytest.mark.asyncio
    async def test_successful_connection(self):
        """Happy path returns success=True with version and table info."""
        svc = make_service()
        svc.get_instance = AsyncMock(
            return_value={
                "state": "READY",
                "name": "inst",
                "read_write_dns": "h.example.com",
            }
        )
        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        mock_session = AsyncMock()
        version_result = MagicMock()
        version_result.scalar = MagicMock(return_value="PostgreSQL 14.0")
        schema_result = MagicMock()
        schema_result.scalar = MagicMock(return_value="kasal")  # has kasal schema
        table_result = MagicMock()
        table_result.scalar = MagicMock(return_value=25)  # 25 tables

        mock_session.execute = AsyncMock(
            side_effect=[version_result, schema_result, table_result]
        )
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)

        mock_engine = AsyncMock()
        mock_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_engine
        )

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch(
                "src.services.databricks.lakebase.service.AsyncSession",
                return_value=mock_session,
            ),
        ):
            result = await svc.test_connection("inst")
        assert result["success"] is True
        assert result["version"] == "PostgreSQL 14.0"


class TestGetWorkspaceInfo:

    @pytest.mark.asyncio
    async def test_raises_when_lakebase_not_enabled(self):
        """BadRequestError is raised when Lakebase is disabled."""
        svc = make_service()
        svc.get_config = AsyncMock(return_value={"enabled": False})
        with pytest.raises(Exception, match="Lakebase is not enabled"):
            await svc.get_workspace_info()

    @pytest.mark.asyncio
    async def test_returns_workspace_url_and_org_id(self):
        svc = make_service()
        svc.get_config = AsyncMock(return_value={"enabled": True})
        mock_w = MagicMock()
        mock_w.get_workspace_id.return_value = "123456"
        mock_w.config.host = "https://my-workspace.databricks.com/"
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        result = await svc.get_workspace_info()
        assert result["success"] is True
        assert result["workspace_url"] == "https://my-workspace.databricks.com"
        assert result["organization_id"] == "123456"

    @pytest.mark.asyncio
    async def test_workspace_url_without_trailing_slash(self):
        svc = make_service()
        svc.get_config = AsyncMock(return_value={"enabled": True})
        mock_w = MagicMock()
        mock_w.get_workspace_id.return_value = "999"
        mock_w.config.host = "https://my-workspace.databricks.com"
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        result = await svc.get_workspace_info()
        assert not result["workspace_url"].endswith("/")


@patch(
    "src.services.databricks.lakebase.preflight.preflight_via_service",
    AsyncMock(return_value={"status": "healthy"}),
)
class TestEnableLakebase:

    @pytest.mark.asyncio
    async def test_enable_lakebase_updates_config(self):
        svc = make_service()
        svc.get_config = AsyncMock(
            return_value={"enabled": False, "instance_status": "NOT_CREATED"}
        )
        svc.save_config = AsyncMock(return_value={"enabled": True})

        result = await svc.enable_lakebase("my-inst", "host.example.com")
        assert result["success"] is True
        svc.save_config.assert_awaited_once()
        saved_config = svc.save_config.call_args[0][0]
        assert saved_config["enabled"] is True
        assert saved_config["instance_name"] == "my-inst"
        assert saved_config["endpoint"] == "host.example.com"
        assert saved_config["migration_completed"] is True

    @pytest.mark.asyncio
    async def test_enable_lakebase_returns_success_message(self):
        svc = make_service()
        svc.get_config = AsyncMock(return_value={})
        svc.save_config = AsyncMock(return_value={"enabled": True})

        result = await svc.enable_lakebase("inst", "h.example.com")
        assert (
            "success" in result["message"].lower()
            or "enabled" in result["message"].lower()
        )
