"""API-key row, service and session builders for the ApiKeysService tests."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.settings.api_keys import ApiKeysService


def make_api_key(**overrides):
    """Return a lightweight mock that behaves like an ApiKey ORM instance."""
    defaults = dict(
        id=1,
        name="OPENAI_API_KEY",
        encrypted_value="enc_value_123",
        description="test key",
        group_id="grp_1",
        created_by_email="user@example.com",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def build_service(group_id="grp_1"):
    """
    Construct an ApiKeysService with a mocked AsyncSession and
    a mocked repository, returning (service, mock_repo).
    """
    session = AsyncMock()
    with (
        patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
        patch("src.services.settings.api_keys.EncryptionUtils"),
    ):
        repo = AsyncMock()
        RepoClass.return_value = repo
        service = ApiKeysService(session, group_id=group_id)
        # Replace the repository with the mock we control
        service.repository = repo
    return service, repo


def mock_routed_scoped_session():
    """
    Build a mock that works as an async context manager, mimicking
    ``async with routed_scoped_session() as session:``.
    Returns (factory_mock, session_mock) so callers can configure
    the session mock's repository behaviour.
    """
    mock_session = AsyncMock()
    mock_ctx = AsyncMock()
    mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
    mock_ctx.__aexit__ = AsyncMock(return_value=False)
    factory_mock = MagicMock(return_value=mock_ctx)
    return factory_mock, mock_session
