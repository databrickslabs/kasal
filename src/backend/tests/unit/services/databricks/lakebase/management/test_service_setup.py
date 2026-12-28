"""DatabaseManagementService construction, permission checks and the user-token path."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestDatabaseManagementServiceInit:
    """Tests for DatabaseManagementService.__init__."""

    def test_init_stores_session(self, mock_session, mock_repository):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        svc = DatabaseManagementService(
            session=mock_session, repository=mock_repository
        )
        assert svc.session is mock_session

    def test_init_uses_provided_repository(self, mock_session, mock_repository):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        svc = DatabaseManagementService(
            session=mock_session, repository=mock_repository
        )
        assert svc.repository is mock_repository

    def test_init_creates_default_repository_when_none(self, mock_session):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository"
        ) as MockRepo:
            mock_repo_instance = MagicMock()
            MockRepo.return_value = mock_repo_instance
            svc = DatabaseManagementService(session=mock_session, repository=None)
            MockRepo.assert_called_once_with(session=mock_session, user_token=None)
            assert svc.repository is mock_repo_instance

    def test_init_passes_user_token_to_default_repository(self, mock_session):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        with patch(
            "src.services.databricks.lakebase.management.DatabaseBackupRepository"
        ) as MockRepo:
            MockRepo.return_value = MagicMock()
            DatabaseManagementService(
                session=mock_session, repository=None, user_token="tok123"
            )
            MockRepo.assert_called_once_with(session=mock_session, user_token="tok123")

    def test_init_stores_user_token(self, mock_session, mock_repository):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        svc = DatabaseManagementService(
            session=mock_session, repository=mock_repository, user_token="abc"
        )
        assert svc.user_token == "abc"

    def test_init_user_token_defaults_to_none(self, mock_session, mock_repository):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        svc = DatabaseManagementService(
            session=mock_session, repository=mock_repository
        )
        assert svc.user_token is None


class TestCheckUserPermission:
    """Tests for DatabaseManagementService.check_user_permission."""

    @pytest.mark.asyncio
    async def test_permission_always_granted(self, service):
        """Current implementation always grants permission."""
        result = await service.check_user_permission(user_email="user@example.com")

        assert result["has_permission"] is True
        assert result["user_email"] == "user@example.com"
        assert "reason" in result

    @pytest.mark.asyncio
    async def test_permission_with_different_email(self, service):
        """Permission is granted regardless of email address."""
        result = await service.check_user_permission(user_email="admin@corp.com")

        assert result["has_permission"] is True
        assert result["user_email"] == "admin@corp.com"

    @pytest.mark.asyncio
    async def test_permission_with_session_param(self, service):
        """Session parameter is accepted but not currently used."""
        extra_session = AsyncMock()
        result = await service.check_user_permission(
            user_email="user@example.com", session=extra_session
        )

        assert result["has_permission"] is True

    @pytest.mark.asyncio
    async def test_permission_with_user_token(self, service):
        """User token parameter is accepted but not currently used."""
        result = await service.check_user_permission(
            user_email="user@example.com", user_token="tok"
        )

        assert result["has_permission"] is True

    @pytest.mark.asyncio
    async def test_permission_exception_defaults_to_allow(self, service):
        """Even when an exception occurs, permission defaults to allowed."""
        # Force an exception inside the try block by patching the logger
        with patch("src.services.databricks.lakebase.management.logger") as mock_logger:
            mock_logger.info.side_effect = RuntimeError("logging failed")
            result = await service.check_user_permission(user_email="user@example.com")

        assert result["has_permission"] is True
        assert (
            "failed" in result["reason"].lower()
            or "defaulting" in result["reason"].lower()
        )


class TestServiceWithUserToken:
    """Tests verifying behavior when user_token is set at construction time."""

    @pytest.mark.asyncio
    async def test_user_token_stored(self, service_with_token):
        assert service_with_token.user_token == "test-obo-token"

    @pytest.mark.asyncio
    async def test_export_works_with_token(self, service_with_token, mock_repository):
        """Export still works when user_token is set."""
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
            mock_repository.list_backups.return_value = []

            result = await service_with_token.export_to_volume(catalog="c", schema="s")

        assert result["success"] is True
