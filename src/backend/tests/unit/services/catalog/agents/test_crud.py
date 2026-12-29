"""AgentService: construction and the CRUD operations without a group."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.agent import Agent
from src.repositories.agent_repository import AgentRepository
from src.schemas.agent import AgentCreate, AgentUpdate
from src.services.catalog.agents import AgentService

from .support import MockAgent, patch_isolated_session


class TestAgentServiceInit:
    """Test cases for AgentService initialization."""

    def test_init_with_defaults(self, mock_session):
        """Test initialization with default parameters."""
        service = AgentService(session=mock_session)

        assert service.session == mock_session
        assert service.repository_class == AgentRepository
        assert service.model_class == Agent
        assert isinstance(service.repository, AgentRepository)

    def test_init_with_custom_classes(self, mock_session):
        """Test initialization with custom repository and model classes."""
        mock_repo_class = MagicMock()
        mock_model_class = MagicMock()

        service = AgentService(
            session=mock_session,
            repository_class=mock_repo_class,
            model_class=mock_model_class,
        )

        assert service.repository_class == mock_repo_class
        assert service.model_class == mock_model_class
        mock_repo_class.assert_called_once_with(mock_session)


class TestAgentServiceGet:
    """Test cases for get method."""

    @pytest.mark.asyncio
    async def test_get_success(self, agent_service, mock_repository):
        """Test successful agent retrieval."""
        agent = MockAgent()
        mock_repository.get.return_value = agent

        result = await agent_service.get("agent-123")

        assert result == agent
        mock_repository.get.assert_called_once_with("agent-123")

    @pytest.mark.asyncio
    async def test_get_not_found(self, agent_service, mock_repository):
        """Test get when agent is not found."""
        mock_repository.get.return_value = None

        result = await agent_service.get("non-existent")

        assert result is None
        mock_repository.get.assert_called_once_with("non-existent")


class TestAgentServiceCreate:
    """Test cases for create method."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, agent_service, mock_repository, sample_agent_create
    ):
        """Test successful agent creation."""
        created_agent = MockAgent(
            name=sample_agent_create.name, role=sample_agent_create.role
        )
        mock_repository.create.return_value = created_agent

        result = await agent_service.create(sample_agent_create)

        assert result == created_agent
        mock_repository.create.assert_called_once()
        call_args = mock_repository.create.call_args[0][0]
        assert call_args["name"] == "New Agent"
        assert call_args["role"] == "Developer"

    @pytest.mark.asyncio
    async def test_create_with_minimal_data(self, agent_service, mock_repository):
        """Test creation with minimal required data."""
        minimal_data = AgentCreate(
            name="Minimal Agent",
            role="Basic Role",
            goal="Basic Goal",
            backstory="Basic Backstory",
        )
        created_agent = MockAgent(name="Minimal Agent")
        mock_repository.create.return_value = created_agent

        result = await agent_service.create(minimal_data)

        assert result == created_agent
        mock_repository.create.assert_called_once()


class TestAgentServiceFindByName:
    """Test cases for find_by_name method."""

    @pytest.mark.asyncio
    async def test_find_by_name_success(self, agent_service, mock_repository):
        """Test successful find by name."""
        agent = MockAgent(name="Specific Agent")
        mock_repository.find_by_name.return_value = agent

        result = await agent_service.find_by_name("Specific Agent")

        assert result == agent
        mock_repository.find_by_name.assert_called_once_with("Specific Agent")

    @pytest.mark.asyncio
    async def test_find_by_name_not_found(self, agent_service, mock_repository):
        """Test find by name when agent doesn't exist."""
        mock_repository.find_by_name.return_value = None

        result = await agent_service.find_by_name("Non-existent Agent")

        assert result is None
        mock_repository.find_by_name.assert_called_once_with("Non-existent Agent")


class TestAgentServiceFindAll:
    """Test cases for find_all method."""

    @pytest.mark.asyncio
    async def test_find_all_success(self, agent_service, mock_repository):
        """Test successful find all agents."""
        agents = [
            MockAgent(id="agent-1", name="Agent 1"),
            MockAgent(id="agent-2", name="Agent 2"),
            MockAgent(id="agent-3", name="Agent 3"),
        ]
        mock_repository.find_all.return_value = agents

        result = await agent_service.find_all()

        assert result == agents
        assert len(result) == 3
        mock_repository.find_all.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_all_empty(self, agent_service, mock_repository):
        """Test find all when no agents exist."""
        mock_repository.find_all.return_value = []

        result = await agent_service.find_all()

        assert result == []
        mock_repository.find_all.assert_called_once()


class TestAgentServiceUpdateWithPartialData:
    """Test cases for update_with_partial_data method."""

    @pytest.mark.asyncio
    async def test_update_with_partial_data_success(
        self, agent_service, mock_repository, sample_agent_update
    ):
        """Test successful partial update."""
        updated_agent = MockAgent(
            name=sample_agent_update.name, role=sample_agent_update.role
        )
        mock_repository.update.return_value = updated_agent

        result = await agent_service.update_with_partial_data(
            "agent-123", sample_agent_update
        )

        assert result == updated_agent
        mock_repository.update.assert_called_once()
        call_args = mock_repository.update.call_args[0]
        assert call_args[0] == "agent-123"
        assert "name" in call_args[1]
        assert "role" in call_args[1]

    @pytest.mark.asyncio
    async def test_update_with_partial_data_no_fields(
        self, agent_service, mock_repository
    ):
        """Test update with no fields set (all None)."""
        empty_update = AgentUpdate()
        existing_agent = MockAgent()
        mock_repository.get.return_value = existing_agent

        result = await agent_service.update_with_partial_data("agent-123", empty_update)

        assert result == existing_agent
        mock_repository.update.assert_not_called()
        mock_repository.get.assert_called_once_with("agent-123")

    @pytest.mark.asyncio
    async def test_update_with_partial_data_not_found(
        self, agent_service, mock_repository, sample_agent_update
    ):
        """Test update when agent is not found."""
        mock_repository.update.return_value = None

        result = await agent_service.update_with_partial_data(
            "non-existent", sample_agent_update
        )

        assert result is None
        mock_repository.update.assert_called_once()


class TestAgentServiceDelete:
    """Test cases for delete method."""

    @staticmethod
    def _iso_session_finding(agent):
        """A mock private session whose SELECT returns ``agent``.

        The existence check goes through ``AgentRepository`` (a repositories file)
        rather than ``session.get``, so what has to be stubbed is the query result,
        not the session's own ORM helper.
        """
        iso_session = AsyncMock(spec=AsyncSession)
        found = MagicMock()
        found.scalars.return_value.first.return_value = agent
        iso_session.execute = AsyncMock(return_value=found)
        return iso_session

    @pytest.mark.asyncio
    async def test_delete_success(self, agent_service):
        """Test successful agent deletion (deletes tasks + agent, commits)."""
        iso_session = self._iso_session_finding(MockAgent(id="agent-123"))

        with patch_isolated_session(iso_session):
            result = await agent_service.delete("agent-123")

        assert result is True
        # One SELECT for the existence check, then two deletes (tasks, agents).
        assert iso_session.execute.await_count == 3
        iso_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_delete_not_found(self, agent_service):
        """Test delete when agent is not found."""
        iso_session = self._iso_session_finding(None)

        with patch_isolated_session(iso_session):
            result = await agent_service.delete("non-existent")

        assert result is False
        # Only the existence SELECT ran — no deletes, no commit.
        assert iso_session.execute.await_count == 1
        iso_session.commit.assert_not_awaited()


class TestAgentServiceDeleteAll:
    """Test cases for delete_all method."""

    @pytest.mark.asyncio
    async def test_delete_all_success(self, agent_service):
        """Test successful delete all agents (tasks + agents, commits)."""
        iso_session = AsyncMock(spec=AsyncSession)

        with patch_isolated_session(iso_session):
            await agent_service.delete_all()

        # Two deletes: assigned tasks then all agents, then an explicit commit
        assert iso_session.execute.await_count == 2
        iso_session.commit.assert_awaited_once()
