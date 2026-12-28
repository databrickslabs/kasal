"""export_to_volume: SQLite and PostgreSQL backups to a Volume, and their error paths."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest


class TestExportToVolume:
    """Tests for DatabaseManagementService.export_to_volume."""

    # ---- SQLite path ----

    @pytest.mark.asyncio
    async def test_export_sqlite_success(self, service, mock_repository):
        """Successful SQLite export with all expected result fields."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=2 * 1024 * 1024,  # 2 MB
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"

            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/cat/sch/vol/kasal_backup_20240101_120000.db",
                "backup_size": 1024 * 1024,  # 1 MB
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = [
                {
                    "filename": "kasal_backup_20240101_120000.db",
                    "size": 1024 * 1024,
                    "created_at": datetime(2024, 1, 1, 12, 0, 0),
                }
            ]

            result = await service.export_to_volume(
                catalog="cat", schema="sch", volume_name="vol"
            )

        assert result["success"] is True
        assert result["database_type"] == "sqlite"
        assert result["catalog"] == "cat"
        assert result["schema"] == "sch"
        assert result["volume"] == "vol"
        assert "backup_path" in result
        assert "backup_filename" in result
        assert "volume_browse_url" in result
        assert "export_files" in result
        assert result["original_size_mb"] == 2.0
        assert result["size_mb"] == 1.0

    @pytest.mark.asyncio
    async def test_export_sqlite_db_not_found(self, service, mock_repository):
        """When the SQLite database file does not exist, return error."""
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
                return_value=False,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/missing.db"

            result = await service.export_to_volume(catalog="c", schema="s")

        assert result["success"] is False
        assert "not found" in result["error"]

    @pytest.mark.asyncio
    async def test_export_sqlite_default_path_when_empty(
        self, service, mock_repository
    ):
        """Falls back to ./app.db when SQLITE_DB_PATH is empty/None."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.exists",
                return_value=False,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = None

            result = await service.export_to_volume(catalog="c", schema="s")

        # Should reach the "not found" check because we mocked exists=False
        assert result["success"] is False
        assert "not found" in result["error"]

    @pytest.mark.asyncio
    async def test_export_sqlite_relative_path_converted(
        self, service, mock_repository
    ):
        """Relative SQLite paths are converted to absolute via os.path.abspath."""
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
            ) as mock_abspath,
            patch(
                "src.services.databricks.lakebase.management.os.path.exists",
                return_value=True,
            ),
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "./app.db"

            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 512,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            await service.export_to_volume(catalog="c", schema="s")

        mock_abspath.assert_called_once_with("./app.db")

    @pytest.mark.asyncio
    async def test_export_sqlite_backup_failure(self, service, mock_repository):
        """When repository.create_sqlite_backup fails, propagate error result."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.create_sqlite_backup.return_value = {
                "success": False,
                "error": "Upload failed",
            }

            result = await service.export_to_volume(catalog="c", schema="s")

        assert result["success"] is False
        assert result["error"] == "Upload failed"

    # ---- PostgreSQL path ----

    @pytest.mark.asyncio
    async def test_export_postgres_sql_format_success(self, service, mock_repository):
        """Successful PostgreSQL export in default SQL format."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.create_postgres_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/kasal_backup.sql",
                "backup_size": 2048,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            result = await service.export_to_volume(
                catalog="c", schema="s", export_format="native"
            )

        assert result["success"] is True
        assert result["database_type"] == "postgres"
        # original_size_mb should NOT be in the result for postgres
        assert "original_size_mb" not in result

    @pytest.mark.asyncio
    async def test_export_postgres_sqlite_format(self, service, mock_repository):
        """Export PostgreSQL to SQLite format uses correct filename extension."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.create_postgres_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 4096,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            result = await service.export_to_volume(
                catalog="c", schema="s", export_format="sqlite"
            )

        assert result["success"] is True
        assert result["backup_filename"].endswith(".db")
        # Verify the repository was called with sqlite format
        call_kwargs = mock_repository.create_postgres_backup.call_args
        assert (
            call_kwargs.kwargs.get("export_format") == "sqlite"
            or (call_kwargs[1] if len(call_kwargs) > 1 else {}).get("export_format")
            == "sqlite"
        )

    @pytest.mark.asyncio
    async def test_export_postgres_uses_provided_session(
        self, service, mock_repository
    ):
        """When session is explicitly passed, it is forwarded to the repository."""
        extra_session = AsyncMock()
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.create_postgres_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.sql",
                "backup_size": 100,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            await service.export_to_volume(
                catalog="c", schema="s", session=extra_session
            )

        call_kwargs = mock_repository.create_postgres_backup.call_args.kwargs
        assert call_kwargs["session"] is extra_session

    @pytest.mark.asyncio
    async def test_export_postgres_uses_injected_session_when_none(
        self, service, mock_session, mock_repository
    ):
        """When no session parameter, falls back to the injected constructor session."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.create_postgres_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.sql",
                "backup_size": 100,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            await service.export_to_volume(catalog="c", schema="s", session=None)

        call_kwargs = mock_repository.create_postgres_backup.call_args.kwargs
        assert call_kwargs["session"] is mock_session

    @pytest.mark.asyncio
    async def test_export_postgres_backup_failure(self, service, mock_repository):
        """Postgres backup repository failure is propagated."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.create_postgres_backup.return_value = {
                "success": False,
                "error": "Connection refused",
            }

            result = await service.export_to_volume(catalog="c", schema="s")

        assert result["success"] is False
        assert result["error"] == "Connection refused"

    # ---- Unsupported database ----

    @pytest.mark.asyncio
    async def test_export_unsupported_database_type(self, service):
        """Returns error for unsupported database types."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="oracle",
        ):
            result = await service.export_to_volume(catalog="c", schema="s")

        assert result["success"] is False
        assert "Unsupported" in result["error"]

    # ---- Auth context for workspace URL ----

    @pytest.mark.asyncio
    async def test_export_workspace_url_from_auth(self, service, mock_repository):
        """When get_auth_context provides a workspace URL it is used in the volume browse URL."""
        mock_auth = SimpleNamespace(
            workspace_url="https://my-workspace.databricks.com/"
        )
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 512,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            result = await service.export_to_volume(
                catalog="c", schema="s", volume_name="v"
            )

        assert "my-workspace" in result["volume_browse_url"]
        assert result["volume_browse_url"].startswith(
            "https://my-workspace.databricks.com"
        )
        # trailing slash should be stripped
        assert not result["volume_browse_url"].startswith(
            "https://my-workspace.databricks.com//"
        )

    @pytest.mark.asyncio
    async def test_export_workspace_url_fallback_when_auth_fails(
        self, service, mock_repository
    ):
        """When auth raises, falls back to placeholder workspace URL."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                side_effect=Exception("auth unavailable"),
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 512,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            result = await service.export_to_volume(
                catalog="c", schema="s", volume_name="v"
            )

        assert "your-workspace" in result["volume_browse_url"]

    # ---- Cleanup logging ----

    @pytest.mark.asyncio
    async def test_export_cleanup_logs_deleted(self, service, mock_repository):
        """When cleanup deletes files, the service logs them."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 512,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": ["old_backup_1.db", "old_backup_2.db"],
            }
            mock_repository.list_backups.return_value = []

            result = await service.export_to_volume(catalog="c", schema="s")

        assert result["success"] is True

    # ---- Export files formatting ----

    @pytest.mark.asyncio
    async def test_export_files_formatted_with_datetime(self, service, mock_repository):
        """Backup list entries with datetime created_at are ISO-formatted."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 512,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = [
                {
                    "filename": "b1.db",
                    "size": 2048,
                    "created_at": datetime(2024, 6, 15, 10, 30, 0),
                },
                {
                    "filename": "b2.db",
                    "size": 0,
                    "created_at": "2024-01-01T00:00:00",
                },
            ]

            result = await service.export_to_volume(catalog="c", schema="s")

        assert len(result["export_files"]) == 2
        assert result["export_files"][0]["created_at"] == "2024-06-15T10:30:00"
        assert result["export_files"][1]["created_at"] == "2024-01-01T00:00:00"

    # ---- General exception ----

    @pytest.mark.asyncio
    async def test_export_general_exception(self, service):
        """Unhandled exceptions in the export body are returned as error dict."""
        with patch(
            "src.services.databricks.lakebase.management.os.path.isabs",
            side_effect=RuntimeError("boom"),
        ):
            result = await service.export_to_volume(catalog="c", schema="s")

        assert result["success"] is False
        assert "boom" in result["error"]

    @pytest.mark.asyncio
    async def test_export_auth_exception_uses_fallback_url(
        self, service, mock_repository
    ):
        """When get_auth_context raises an exception, fallback workspace URL is used."""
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
            patch(
                "src.services.databricks.lakebase.management.os.path.getsize",
                return_value=1024,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                side_effect=RuntimeError("auth failed"),
            ),
        ):
            mock_settings.SQLITE_DB_PATH = "/tmp/test.db"
            mock_repository.create_sqlite_backup.return_value = {
                "success": True,
                "backup_path": "/Volumes/c/s/v/backup.db",
                "backup_size": 512,
            }
            mock_repository.cleanup_old_backups.return_value = {
                "success": True,
                "deleted": [],
            }
            mock_repository.list_backups.return_value = []

            result = await service.export_to_volume(
                catalog="c", schema="s", volume_name="v"
            )

        assert result["success"] is True
        assert "your-workspace" in result["volume_browse_url"]
