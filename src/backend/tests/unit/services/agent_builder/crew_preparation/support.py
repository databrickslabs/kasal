"""The shared CrewPreparation fixtures, as a base class the suites inherit."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation
from tests.unit.services.agent_builder.crew_preparation_config import sample_crew_config


class CrewPreparationCase:
    """Fixtures shared by the CrewPreparation suites (not collected)."""

    @pytest.fixture
    def sample_config(self):
        """Sample crew configuration."""
        return sample_crew_config()

    @pytest.fixture
    def mock_tool_service(self):
        """Mock tool service."""
        tool_service = MagicMock()
        tool_service.get_tool = AsyncMock()
        return tool_service

    @pytest.fixture
    def mock_tool_factory(self):
        """Mock tool factory."""
        tool_factory = MagicMock()
        tool_factory.create_tool = AsyncMock()
        return tool_factory

    @pytest.fixture
    def crew_preparation(self, sample_config, mock_tool_service, mock_tool_factory):
        """CrewPreparation instance with sample config."""
        return CrewPreparation(sample_config, mock_tool_service, mock_tool_factory)
