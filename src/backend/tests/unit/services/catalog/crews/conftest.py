"""Fixtures shared by the CrewService suites."""

from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.crew_repository import CrewRepository
from src.schemas.crew import CrewCreate, CrewUpdate
from src.services.catalog.crews import CrewService
from src.utils.user_context import GroupContext


@pytest.fixture
def mock_session():
    """Create a mock database session."""
    return AsyncMock(spec=AsyncSession)


@pytest.fixture
def mock_repository():
    """Create a mock crew repository."""
    return AsyncMock(spec=CrewRepository)


@pytest.fixture
def crew_service(mock_session, mock_repository):
    """Create a crew service with mocked dependencies."""
    with patch(
        "src.services.catalog.crews.CrewRepository", return_value=mock_repository
    ):
        service = CrewService(session=mock_session)
        service.repository = mock_repository
        return service


@pytest.fixture
def sample_crew_create():
    """Create a sample crew creation schema."""
    return CrewCreate(
        name="New Crew",
        agent_ids=["agent-1", "agent-2"],
        task_ids=["task-1", "task-2"],
        nodes=[
            {
                "id": "node-1",
                "type": "agent",
                "position": {"x": 100, "y": 100},
                "data": {"label": "Test Agent"},
            }
        ],
        edges=[{"id": "edge-1", "source": "node-1", "target": "node-2"}],
    )


@pytest.fixture
def sample_crew_update():
    """Create a sample crew update schema."""
    return CrewUpdate(
        name="Updated Crew",
        agent_ids=["agent-1", "agent-3"],
        task_ids=["task-1", "task-3"],
    )


@pytest.fixture
def sample_group_context():
    """Create a sample group context."""
    return GroupContext(
        group_ids=["group-123", "group-456"],
        group_email="test@example.com",
        email_domain="example.com",
        user_id="user-123",
    )
