"""A DatabaseManagementService over a mocked session and backup repository."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest


@pytest.fixture
def mock_session():
    """Create a mock async database session."""
    session = AsyncMock()
    session.bind = None
    session.get_bind = MagicMock(
        return_value=SimpleNamespace(dialect=SimpleNamespace(name="sqlite"))
    )
    return session


@pytest.fixture
def mock_repository():
    """A mock DatabaseBackupRepository; PostgreSQL sessions are in 'public'."""
    repo = AsyncMock()
    repo.get_current_schema = AsyncMock(return_value="public")
    repo.list_backups = AsyncMock(return_value=[])
    repo.cleanup_old_backups = AsyncMock(return_value={"success": True, "deleted": []})
    return repo


@pytest.fixture
def service(mock_session, mock_repository):
    """Create a DatabaseManagementService with mocked dependencies."""
    from src.services.databricks.lakebase.management import DatabaseManagementService

    return DatabaseManagementService(
        session=mock_session,
        repository=mock_repository,
        user_token=None,
    )


@pytest.fixture
def service_with_token(mock_session, mock_repository):
    """Create a DatabaseManagementService with a user token."""
    from src.services.databricks.lakebase.management import DatabaseManagementService

    return DatabaseManagementService(
        session=mock_session,
        repository=mock_repository,
        user_token="test-obo-token",
    )
