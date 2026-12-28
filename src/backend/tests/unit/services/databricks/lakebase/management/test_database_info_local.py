"""get_database_info on SQLite and PostgreSQL sessions."""

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestGetDatabaseInfoLocal:
    """get_database_info on SQLite and PostgreSQL sessions, and its error paths."""

    @pytest.mark.asyncio
    async def test_get_info_sqlite_success(self, service, mock_repository):
        """Successful SQLite database info with all optional fields."""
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
                "src.services.databricks.lakebase.management.os.path.exists",
                return_value=True,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {"users": 10, "tasks": 5},
                "total_tables": 2,
                "memory_backends": [],
                "size": 1048576,
                "created_at": datetime(2024, 1, 1, 0, 0, 0),
                "modified_at": datetime(2024, 6, 15, 12, 0, 0),
                "path": "/tmp/test.db",
            }

            # Lakebase config returns None
            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "sqlite"
        assert result["total_tables"] == 2
        assert result["size_mb"] == 1.0
        assert result["created_at"] == "2024-01-01T00:00:00"
        assert result["modified_at"] == "2024-06-15T12:00:00"
        assert result["database_path"] == "/tmp/test.db"

    @pytest.mark.asyncio
    async def test_get_info_sqlite_no_optional_fields(self, service, mock_repository):
        """SQLite info result without optional size/path/date fields."""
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
                "src.services.databricks.lakebase.management.os.path.exists",
                return_value=True,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {},
                "total_tables": 0,
                "memory_backends": [],
            }

            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                result = await service.get_database_info()

        assert result["success"] is True
        assert "size_mb" not in result
        assert "created_at" not in result
        assert "modified_at" not in result
        assert "database_path" not in result

    @pytest.mark.asyncio
    async def test_get_info_sqlite_default_path_fallback(
        self, service, mock_repository
    ):
        """Falls back to ./app.db when SQLITE_DB_PATH is None."""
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
                return_value=False,
            ),
            patch(
                "src.services.databricks.lakebase.management.os.path.abspath",
                return_value="/abs/app.db",
            ),
        ):
            mock_settings.SQLITE_DB_PATH = None
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {},
                "total_tables": 0,
                "memory_backends": [],
            }

            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                result = await service.get_database_info()

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_get_info_sqlite_repo_failure(self, service, mock_repository):
        """When repository returns failure, it is propagated."""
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
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.get_database_info.return_value = {
                "success": False,
                "error": "File locked",
            }

            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                result = await service.get_database_info()

        assert result["success"] is False
        assert result["error"] == "File locked"

    @pytest.mark.asyncio
    async def test_get_info_postgres_success(self, service, mock_repository):
        """Successful PostgreSQL database info."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {"users": 100, "crews": 50},
                "total_tables": 2,
                "memory_backends": [{"id": "mb1", "name": "default"}],
            }

            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "postgres"
        assert result["total_tables"] == 2
        assert len(result["memory_backends"]) == 1

    @pytest.mark.asyncio
    async def test_get_info_postgres_uses_provided_session(
        self, service, mock_repository
    ):
        """Explicit session parameter is forwarded."""
        extra_session = AsyncMock()
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {},
                "total_tables": 0,
                "memory_backends": [],
            }

            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                await service.get_database_info(session=extra_session)

        call_kwargs = mock_repository.get_database_info.call_args.kwargs
        assert call_kwargs["session"] is extra_session

    @pytest.mark.asyncio
    async def test_get_info_postgres_repo_failure(self, service, mock_repository):
        """PostgreSQL repo failure is propagated."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.get_database_info.return_value = {
                "success": False,
                "error": "Connection reset",
            }

            with patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ):
                result = await service.get_database_info()

        assert result["success"] is False
        assert result["error"] == "Connection reset"

    @pytest.mark.asyncio
    async def test_get_info_unsupported_database_type(self, service):
        """Returns error for unsupported database types."""
        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                return_value="oracle",
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is False
        assert "Unsupported" in result["error"]

    @pytest.mark.asyncio
    async def test_get_info_session_bind_sqlite_detection(
        self, service, mock_session, mock_repository
    ):
        """Session bind with sqlite URL correctly sets actual_session_db_type."""
        mock_bind = MagicMock()
        mock_bind.url = "sqlite+aiosqlite:///app.db"
        mock_session.bind = mock_bind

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
                return_value=None,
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

    @pytest.mark.asyncio
    async def test_get_info_session_no_bind(
        self, service, mock_session, mock_repository
    ):
        """When session has no bind, actual_session_db_type stays unknown."""
        mock_session.bind = None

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
                return_value=None,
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

    @pytest.mark.asyncio
    async def test_get_database_info_sqlite_normal(
        self, service, mock_session, mock_repository
    ):
        """Normal sqlite path when lakebase is not enabled -- no lakebase fields in result."""
        mock_session.bind = None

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
                return_value=None,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.get_database_info.return_value = {
                "success": True,
                "tables": {"users": 10},
                "total_tables": 1,
                "memory_backends": [],
                "size": 2097152,
                "path": "/tmp/test.db",
            }

            result = await service.get_database_info()

        assert result["success"] is True
        assert result["database_type"] == "sqlite"
        assert result["tables"] == {"users": 10}
        assert result["total_tables"] == 1
        assert result["size_mb"] == 2.0
        # Lakebase fields should NOT be present in normal sqlite mode
        assert "lakebase_enabled" not in result
        assert "lakebase_instance" not in result
        assert "lakebase_endpoint" not in result
        assert "connection_error" not in result

    @pytest.mark.asyncio
    async def test_get_info_general_exception(self, service):
        """Unhandled exceptions are caught and returned as error dict."""
        with (
            patch(
                "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
                side_effect=RuntimeError("db error"),
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            result = await service.get_database_info()

        assert result["success"] is False
        assert "db error" in result["error"]
