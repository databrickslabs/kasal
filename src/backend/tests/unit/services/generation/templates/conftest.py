"""Fixtures shared by the TemplateGenerationService tests."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.generation.templates import TemplateGenerationService

from .support import VALID_GROUP_ID


@pytest.fixture
def mock_session():
    """Provide a lightweight mock database session."""
    return MagicMock(name="mock_session")


@pytest.fixture
def service(mock_session):
    """
    Build a TemplateGenerationService with patched LLMLogService
    so we never touch the real DB for logging.
    """
    with patch("src.services.generation.templates.LLMLogService") as MockLogService:
        mock_log_instance = MagicMock()
        mock_log_instance.create_log = AsyncMock()
        MockLogService.return_value = mock_log_instance
        svc = TemplateGenerationService(mock_session, group_id=VALID_GROUP_ID)
    return svc
