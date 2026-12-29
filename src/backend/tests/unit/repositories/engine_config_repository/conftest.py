"""Session, repository and sample-config fixtures for the EngineConfigRepository tests."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.engine_config_repository import EngineConfigRepository

from .support import MockEngineConfig


@pytest.fixture
def mock_async_session():
    """Create a mock async database session."""
    session = AsyncMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.add = AsyncMock()
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.refresh = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture
def engine_config_repository(mock_async_session):
    """Create an engine config repository with async session."""
    return EngineConfigRepository(session=mock_async_session)


@pytest.fixture
def sample_engine_configs():
    """Create sample engine configs for testing."""
    return [
        MockEngineConfig(
            id=1,
            engine_name="kasal",
            engine_type="workflow",
            config_key="flow_enabled",
            config_value="true",
            enabled=True,
        ),
        MockEngineConfig(
            id=2,
            engine_name="kasal",
            engine_type="workflow",
            config_key="max_iterations",
            config_value="10",
            enabled=True,
        ),
        MockEngineConfig(
            id=3,
            engine_name="langchain",
            engine_type="chain",
            config_key="temperature",
            config_value="0.7",
            enabled=False,
        ),
        MockEngineConfig(
            id=4,
            engine_name="openai",
            engine_type="llm",
            config_key="model",
            config_value="gpt-4",
            enabled=True,
        ),
    ]
