"""get_database_info when Lakebase is (or is partly) enabled."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestGetDatabaseInfoLakebase:
    """get_database_info when Lakebase is (or is partly) enabled."""

    @pytest.mark.asyncio
    async def test_get_info_lakebase_success(
        self, service, mock_session, mock_repository
    ):
        """Successful Lakebase database info with endpoint."""
        # Give the mock session a bind with postgres URL
        mock_bind = MagicMock()
        mock_bind.url = "postgresql+asyncpg://user" ":pass@host/db"
        mock_session.bind = mock_bind

        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://lakebase.databricks.com",
            "migration_completed": True,
            "instance_name": "my-lakebase",
        }

        mock_repository.get_database_info.return_value = {
            "success": True,
            "tables": {"users": 50},
            "total_tables": 1,
            "memory_backends": [],
        }

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="postgres",
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "lakebase"
        assert result["lakebase_enabled"] is True
        assert result["lakebase_instance"] == "my-lakebase"
        assert result["lakebase_endpoint"] == "https://lakebase.databricks.com"

    @pytest.mark.asyncio
    async def test_get_info_lakebase_not_fully_enabled(
        self, service, mock_session, mock_repository
    ):
        """Lakebase config present but not fully enabled falls through to normal postgres."""
        mock_bind = MagicMock()
        mock_bind.url = "postgresql+asyncpg://user" ":pass@host/db"
        mock_session.bind = mock_bind

        # enabled=True but migration_completed=False
        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://lakebase.databricks.com",
            "migration_completed": False,
            "instance_name": "my-lakebase",
        }

        mock_repository.get_database_info.return_value = {
            "success": True,
            "tables": {},
            "total_tables": 0,
            "memory_backends": [],
        }

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="postgres",
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is True
        # Not lakebase since migration not completed
        assert result["database_type"] == "postgres"

    @pytest.mark.asyncio
    async def test_get_info_lakebase_enabled_but_session_is_sqlite(
        self, service, mock_session, mock_repository
    ):
        """Lakebase config is enabled but session is actually SQLite -- reports lakebase with connection_error."""
        mock_bind = MagicMock()
        mock_bind.url = "sqlite+aiosqlite:///app.db"
        mock_session.bind = mock_bind

        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://lakebase.databricks.com",
            "migration_completed": True,
            "instance_name": "my-lakebase",
        }

        mock_repository.get_database_info.return_value = {
            "success": True,
            "tables": {},
            "total_tables": 0,
            "memory_backends": [],
        }

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="sqlite",
            ),
            patch(
                "src.services.databricks.lakebase.management.settings"
            ) as mock_settings,
            patch(
                "src.services.databricks.lakebase.management.os.path.isabs",
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            result = await service.get_database_info()

        assert result["success"] is True
        # Lakebase is reported as active backend even though session fell back to sqlite
        assert result["database_type"] == "lakebase"
        assert result["lakebase_enabled"] is True
        assert result["lakebase_instance"] == "my-lakebase"
        assert "connection_error" in result

    @pytest.mark.asyncio
    async def test_get_info_lakebase_repo_failure(
        self, service, mock_session, mock_repository
    ):
        """Lakebase path with repository failure is propagated."""
        mock_bind = MagicMock()
        mock_bind.url = "postgresql+asyncpg://user" ":pass@host/db"
        mock_session.bind = mock_bind

        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://lakebase.databricks.com",
            "migration_completed": True,
            "instance_name": "my-lakebase",
        }

        mock_repository.get_database_info.return_value = {
            "success": False,
            "error": "Lakebase unreachable",
        }

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="postgres",
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is False
        assert result["error"] == "Lakebase unreachable"

    @pytest.mark.asyncio
    async def test_get_info_lakebase_no_endpoint(
        self, service, mock_session, mock_repository
    ):
        """Lakebase result does not include endpoint key when config has no endpoint."""
        mock_bind = MagicMock()
        mock_bind.url = "postgresql+asyncpg://user" ":pass@host/db"
        mock_session.bind = mock_bind

        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://lakebase.databricks.com",
            "migration_completed": True,
            "instance_name": "my-lakebase",
        }

        mock_repository.get_database_info.return_value = {
            "success": True,
            "tables": {},
            "total_tables": 0,
            "memory_backends": [],
        }

        # Override endpoint to empty string to test no-endpoint branch
        lakebase_cfg_no_endpoint = dict(lakebase_cfg, endpoint="")
        # endpoint is empty but still enabled+migration_completed is False now
        # Actually, empty endpoint means lakebase_enabled will be False
        # Let's test with a valid config but empty endpoint in the config AFTER the check
        # The check does: lakebase_config.get("endpoint") -- truthy check, so empty string
        # is falsy => lakebase_enabled = False. Let's just verify it falls through.

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="postgres",
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg_no_endpoint,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "postgres"

    @pytest.mark.asyncio
    async def test_get_info_lakebase_config_check_exception(
        self, service, mock_repository
    ):
        """Exception when checking lakebase config is caught and code continues."""
        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="sqlite",
            ),
            patch(
                "src.services.databricks.lakebase.management.settings"
            ) as mock_settings,
            patch(
                "src.services.databricks.lakebase.management.os.path.isabs",
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                side_effect=ImportError("module not found"),
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {},
                "total_tables": 0,
                "memory_backends": [],
            }

            result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "sqlite"

    @pytest.mark.asyncio
    async def test_get_database_info_lakebase_enabled_connected(
        self, service, mock_session, mock_repository
    ):
        """When lakebase is enabled and session is postgres, report database_type='lakebase' with tables."""
        mock_bind = MagicMock()
        mock_bind.url = "postgresql+asyncpg://user" ":pass@host/db"
        mock_session.bind = mock_bind

        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://example.com/lakebase",
            "migration_completed": True,
            "instance_name": "test-lakebase-instance",
        }

        mock_repository.get_database_info.return_value = {
            "success": True,
            "tables": {"agents": 20, "tasks": 15, "crews": 5},
            "total_tables": 3,
            "memory_backends": [{"id": "mb1", "name": "default"}],
        }

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="postgres",
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "lakebase"
        assert result["lakebase_enabled"] is True
        assert result["lakebase_instance"] == "test-lakebase-instance"
        assert result["lakebase_endpoint"] == "https://example.com/lakebase"
        assert result["tables"] == {"agents": 20, "tasks": 15, "crews": 5}
        assert result["total_tables"] == 3
        assert result["memory_backends"] == [{"id": "mb1", "name": "default"}]
        assert "connection_error" not in result

    @pytest.mark.asyncio
    async def test_get_database_info_lakebase_enabled_connection_failed(
        self, service, mock_session, mock_repository
    ):
        """When lakebase is enabled but session fell back to sqlite, report 'lakebase' with connection_error."""
        mock_bind = MagicMock()
        mock_bind.url = "sqlite+aiosqlite:///app.db"
        mock_session.bind = mock_bind

        lakebase_cfg = {
            "enabled": True,
            "endpoint": "https://example.com/lakebase",
            "migration_completed": True,
            "instance_name": "my-lakebase",
        }

        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="sqlite",
            ),
            patch(
                "src.services.databricks.lakebase.management.settings"
            ) as mock_settings,
            patch(
                "src.services.databricks.lakebase.management.os.path.isabs",
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_cfg,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "lakebase"
        assert result["lakebase_enabled"] is True
        assert result["lakebase_instance"] == "my-lakebase"
        assert result["lakebase_endpoint"] == "https://example.com/lakebase"
        assert "connection_error" in result
        assert "connection failed" in result["connection_error"].lower()
        assert "fallback" in result["connection_error"].lower()
        assert result["tables"] == {}
        assert result["total_tables"] == 0
        assert result["memory_backends"] == []
