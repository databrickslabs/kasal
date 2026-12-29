"""Fixtures shared by the AgentService suites."""

from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.agent_repository import AgentRepository
from src.schemas.agent import AgentCreate, AgentLimitedUpdate, AgentUpdate
from src.services.catalog.agents import AgentService
from src.utils.user_context import GroupContext


@pytest.fixture
def mock_session():
    """Create a mock database session."""
    session = AsyncMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.scalars = AsyncMock()
    return session


@pytest.fixture
def mock_repository():
    """Create a mock agent repository."""
    repository = AsyncMock(spec=AgentRepository)
    return repository


@pytest.fixture
def agent_service(mock_session, mock_repository):
    """Create an agent service with mocked dependencies."""
    with patch(
        "src.services.catalog.agents.AgentRepository", return_value=mock_repository
    ):
        service = AgentService(session=mock_session)
        service.repository = mock_repository
        return service


@pytest.fixture
def sample_agent_create():
    """Create a sample agent creation schema."""
    return AgentCreate(
        name="New Agent",
        role="Developer",
        goal="Write clean code",
        backstory="Experienced developer with 10 years in Python",
        tools=["code_editor", "debugger"],
    )


@pytest.fixture
def sample_agent_update():
    """Create a sample agent update schema."""
    return AgentUpdate(
        name="Updated Agent",
        role="Senior Developer",
        goal="Lead development team",
        backstory="Now a tech lead",
        tools=["code_editor", "debugger", "git"],
    )


@pytest.fixture
def sample_agent_limited_update():
    """Create a sample agent limited update schema."""
    return AgentLimitedUpdate(name="Limited Update Agent", goal="Updated goal only")


@pytest.fixture
def sample_group_context():
    """Create a sample group context."""
    return GroupContext(
        group_ids=["group-123", "group-456"],
        group_email="test@example.com",
        email_domain="example.com",
        user_id="user-123",
    )
