"""import_from_volume: restoring SQLite and PostgreSQL backups, validation and errors."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestImportFromVolume:
    """Tests for DatabaseManagementService.import_from_volume."""

    # ---- Filename validation ----

    @pytest.mark.asyncio
    async def test_import_rejects_path_traversal_dotdot(self, service):
        result = await service.import_from_volume(
            catalog="c", schema="s", volume_name="v", backup_filename="../evil.db"
        )
        assert result["success"] is False
        assert "Invalid" in result["error"]

    @pytest.mark.asyncio
    async def test_import_rejects_path_traversal_slash(self, service):
        result = await service.import_from_volume(
            catalog="c", schema="s", volume_name="v", backup_filename="path/to/evil.db"
        )
        assert result["success"] is False
        assert "Invalid" in result["error"]

    @pytest.mark.asyncio
    async def test_import_rejects_path_traversal_backslash(self, service):
        result = await service.import_from_volume(
            catalog="c", schema="s", volume_name="v", backup_filename="path\\evil.db"
        )
        assert result["success"] is False
        assert "Invalid" in result["error"]

    # ---- Backup type validation ----

    @pytest.mark.asyncio
    async def test_import_sqlite_rejects_sql_backup(self, service):
        """SQLite database cannot restore a .sql file."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="sqlite",
        ):
            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.sql"
            )
        assert result["success"] is False
        assert "Cannot restore" in result["error"]

    @pytest.mark.asyncio
    async def test_import_sqlite_rejects_json_backup(self, service):
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="sqlite",
        ):
            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.json"
            )
        assert result["success"] is False
        assert "Cannot restore" in result["error"]

    @pytest.mark.asyncio
    async def test_import_postgres_rejects_sqlite_backup(self, service):
        """PostgreSQL database cannot restore a .db file."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.db"
            )
        assert result["success"] is False
        assert "Cannot restore" in result["error"]

    @pytest.mark.asyncio
    async def test_import_postgres_rejects_unknown_backup(self, service):
        """PostgreSQL rejects files with unknown extensions."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            result = await service.import_from_volume(
                catalog="c",
                schema="s",
                volume_name="v",
                backup_filename="backup.tar.gz",
            )
        assert result["success"] is False
        assert "Cannot restore" in result["error"]

    # ---- Successful SQLite import ----

    @pytest.mark.asyncio
    async def test_import_sqlite_success(self, service, mock_repository):
        """Successful SQLite import disposes engine and returns expected result."""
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
            mock_repository.restore_sqlite_backup.return_value = {
                "success": True,
                "restored_size": 2048,
            }

            # Mock the engine.dispose call
            mock_engine = AsyncMock()
            with patch(
                "src.services.databricks.lakebase.management.engine",
                mock_engine,
                create=True,
            ):
                # The import triggers a lazy import of engine; we need to mock at the import site
                with patch.dict(
                    "sys.modules", {"src.db.session": MagicMock(engine=mock_engine)}
                ):
                    result = await service.import_from_volume(
                        catalog="c",
                        schema="s",
                        volume_name="v",
                        backup_filename="backup.db",
                    )

        assert result["success"] is True
        assert result["database_type"] == "sqlite"
        assert result["imported_from"] == "/Volumes/c/s/v/backup.db"
        assert result["size_mb"] == 0.0

    @pytest.mark.asyncio
    async def test_import_sqlite_default_path(self, service, mock_repository):
        """Falls back to default path when SQLITE_DB_PATH is None."""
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
            mock_repository.restore_sqlite_backup.return_value = {
                "success": True,
                "restored_size": 1024,
            }

            with patch.dict(
                "sys.modules", {"src.db.session": MagicMock(engine=AsyncMock())}
            ):
                result = await service.import_from_volume(
                    catalog="c",
                    schema="s",
                    volume_name="v",
                    backup_filename="backup.db",
                )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_import_sqlite_engine_dispose_failure_ignored(
        self, service, mock_repository
    ):
        """If engine dispose fails the import is still considered successful."""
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
            mock_repository.restore_sqlite_backup.return_value = {
                "success": True,
                "restored_size": 1024,
            }

            mock_engine = AsyncMock()
            mock_engine.dispose.side_effect = RuntimeError("dispose failed")
            with patch.dict(
                "sys.modules", {"src.db.session": MagicMock(engine=mock_engine)}
            ):
                result = await service.import_from_volume(
                    catalog="c",
                    schema="s",
                    volume_name="v",
                    backup_filename="backup.db",
                )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_import_sqlite_restore_failure(self, service, mock_repository):
        """Failed SQLite restore propagates the error."""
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
            mock_repository.restore_sqlite_backup.return_value = {
                "success": False,
                "error": "Corrupt file",
            }

            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.db"
            )

        assert result["success"] is False
        assert result["error"] == "Corrupt file"

    # ---- Successful PostgreSQL import ----

    @pytest.mark.asyncio
    async def test_import_postgres_sql_success(self, service, mock_repository):
        """Successful PostgreSQL import with .sql file."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.restore_postgres_backup.return_value = {
                "success": True,
                "restored_tables": ["users", "tasks"],
            }

            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.sql"
            )

        assert result["success"] is True
        assert result["database_type"] == "postgres"
        assert result["restored_tables"] == ["users", "tasks"]

    @pytest.mark.asyncio
    async def test_import_postgres_json_success(self, service, mock_repository):
        """Successful PostgreSQL import with .json file."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.restore_postgres_backup.return_value = {
                "success": True,
                "restored_size": 8192,
                "restored_tables": ["agents"],
            }

            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.json"
            )

        assert result["success"] is True
        assert result["size_mb"] == round(8192 / (1024 * 1024), 2)
        assert result["restored_tables"] == ["agents"]

    @pytest.mark.asyncio
    async def test_import_postgres_uses_provided_session(
        self, service, mock_repository
    ):
        """Explicit session is forwarded to the repository."""
        extra_session = AsyncMock()
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.restore_postgres_backup.return_value = {
                "success": True,
            }

            await service.import_from_volume(
                catalog="c",
                schema="s",
                volume_name="v",
                backup_filename="backup.sql",
                session=extra_session,
            )

        call_kwargs = mock_repository.restore_postgres_backup.call_args.kwargs
        assert call_kwargs["session"] is extra_session

    @pytest.mark.asyncio
    async def test_import_postgres_uses_injected_session(
        self, service, mock_session, mock_repository
    ):
        """Falls back to injected session when no session parameter."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="postgres",
        ):
            mock_repository.restore_postgres_backup.return_value = {
                "success": True,
            }

            await service.import_from_volume(
                catalog="c",
                schema="s",
                volume_name="v",
                backup_filename="backup.sql",
                session=None,
            )

        call_kwargs = mock_repository.restore_postgres_backup.call_args.kwargs
        assert call_kwargs["session"] is mock_session

    # ---- Unsupported database type ----

    @pytest.mark.asyncio
    async def test_import_unsupported_database_type(self, service):
        """Returns error for unsupported database types."""
        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository.get_database_type",
            return_value="oracle",
        ):
            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.db"
            )

        # The backup_type would be 'sqlite' (.db extension) but db_type is oracle
        # which is neither 'sqlite' nor 'postgres', so it reaches the else branch
        assert result["success"] is False
        assert "Unsupported" in result["error"]

    # ---- General exception ----

    @pytest.mark.asyncio
    async def test_import_general_exception(self, service):
        """Unhandled exceptions in the import body are returned as error dict."""
        with patch(
            "src.services.databricks.lakebase.management.os.path.isabs",
            side_effect=RuntimeError("kaboom"),
        ):
            result = await service.import_from_volume(
                catalog="c", schema="s", volume_name="v", backup_filename="backup.db"
            )

        assert result["success"] is False
        assert "kaboom" in result["error"]
