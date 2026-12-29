"""Doubles and builders shared by the AgentService suites."""

from contextlib import asynccontextmanager
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.catalog.agents import AgentService


def patch_isolated_session(mock_session):
    """Patch get_isolated_db_session to yield the given mock session.

    Agent delete methods run their write+commit on a private connection via
    get_isolated_db_session(); these tests redirect it to a mock session.
    """

    @asynccontextmanager
    async def _cm():
        yield mock_session

    return patch("src.db.session.get_isolated_db_session", _cm)


# Mock agent model
class MockAgent:
    def __init__(
        self,
        id="agent-123",
        name="Test Agent",
        role="Test Role",
        goal="Test Goal",
        backstory="Test Backstory",
        tools=None,
        tool_configs=None,
        group_id="group-123",
        created_by_email="test@example.com",
    ):
        self.id = id
        self.name = name
        self.role = role
        self.goal = goal
        self.backstory = backstory
        self.tools = tools or ["tool1", "tool2"]
        self.tool_configs = tool_configs
        self.group_id = group_id
        self.created_by_email = created_by_email
        self.created_at = datetime.utcnow()
        self.updated_at = datetime.utcnow()


def make_service():
    session = AsyncMock()
    with patch("src.services.catalog.agents.AgentRepository") as MockRepo:
        mock_repo = AsyncMock()
        MockRepo.return_value = mock_repo
        svc = AgentService(session)
        svc.repository = mock_repo
    return svc


def make_agent(id="a1", tool_configs=None):
    agent = MagicMock()
    agent.id = id
    agent.tool_configs = tool_configs
    return agent
