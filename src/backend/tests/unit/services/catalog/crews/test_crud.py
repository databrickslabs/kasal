"""CrewService: construction and the CRUD operations without a group."""

from unittest.mock import patch
from uuid import uuid4

import pytest

from src.repositories.crew_repository import CrewRepository
from src.schemas.crew import CrewCreate, CrewUpdate
from src.services.catalog.crews import CrewService

from .support import MockCrew


class TestCrewServiceInit:
    """Test cases for CrewService initialization."""

    def test_init_success(self, mock_session):
        """Test successful initialization."""
        service = CrewService(session=mock_session)

        assert service.session == mock_session
        assert isinstance(service.repository, CrewRepository)


class TestCrewServiceGet:
    """Test cases for get method."""

    @pytest.mark.asyncio
    async def test_get_success(self, crew_service, mock_repository):
        """Test successful crew retrieval."""
        crew_id = uuid4()
        crew = MockCrew(id=crew_id)
        mock_repository.get.return_value = crew

        result = await crew_service.get(crew_id)

        assert result == crew
        mock_repository.get.assert_called_once_with(crew_id)

    @pytest.mark.asyncio
    async def test_get_not_found(self, crew_service, mock_repository):
        """Test get when crew is not found."""
        crew_id = uuid4()
        mock_repository.get.return_value = None

        result = await crew_service.get(crew_id)

        assert result is None
        mock_repository.get.assert_called_once_with(crew_id)


class TestCrewServiceCreate:
    """Test cases for create method."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, crew_service, mock_repository, sample_crew_create
    ):
        """Test successful crew creation."""
        created_crew = MockCrew(name=sample_crew_create.name)
        mock_repository.create.return_value = created_crew

        result = await crew_service.create(sample_crew_create)

        assert result == created_crew
        mock_repository.create.assert_called_once()
        call_args = mock_repository.create.call_args[0][0]
        assert call_args["name"] == "New Crew"


class TestCrewServiceFindByName:
    """Test cases for find_by_name method."""

    @pytest.mark.asyncio
    async def test_find_by_name_success(self, crew_service, mock_repository):
        """Test successful find by name."""
        crew = MockCrew(name="Specific Crew")
        mock_repository.find_by_name.return_value = crew

        result = await crew_service.find_by_name("Specific Crew")

        assert result == crew
        mock_repository.find_by_name.assert_called_once_with("Specific Crew")

    @pytest.mark.asyncio
    async def test_find_by_name_not_found(self, crew_service, mock_repository):
        """Test find by name when crew doesn't exist."""
        mock_repository.find_by_name.return_value = None

        result = await crew_service.find_by_name("Non-existent Crew")

        assert result is None
        mock_repository.find_by_name.assert_called_once_with("Non-existent Crew")


class TestCrewServiceFindAll:
    """Test cases for find_all method."""

    @pytest.mark.asyncio
    async def test_find_all_success(self, crew_service, mock_repository):
        """Test successful find all crews."""
        crews = [
            MockCrew(id=uuid4(), name="Crew 1"),
            MockCrew(id=uuid4(), name="Crew 2"),
            MockCrew(id=uuid4(), name="Crew 3"),
        ]
        mock_repository.find_all.return_value = crews

        result = await crew_service.find_all()

        assert result == crews
        assert len(result) == 3
        mock_repository.find_all.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_all_empty(self, crew_service, mock_repository):
        """Test find all when no crews exist."""
        mock_repository.find_all.return_value = []

        result = await crew_service.find_all()

        assert result == []
        mock_repository.find_all.assert_called_once()


class TestCrewServiceUpdateWithPartialData:
    """Test cases for update_with_partial_data method."""

    @pytest.mark.asyncio
    async def test_update_with_partial_data_success(
        self, crew_service, mock_repository, sample_crew_update
    ):
        """Test successful partial update."""
        crew_id = uuid4()
        updated_crew = MockCrew(id=crew_id, name=sample_crew_update.name)
        mock_repository.update.return_value = updated_crew

        result = await crew_service.update_with_partial_data(
            crew_id, sample_crew_update
        )

        assert result == updated_crew
        mock_repository.update.assert_called_once()
        call_args = mock_repository.update.call_args[0]
        assert call_args[0] == crew_id
        assert "name" in call_args[1]

    @pytest.mark.asyncio
    async def test_update_with_partial_data_no_fields(
        self, crew_service, mock_repository
    ):
        """Test update with no fields set (all None)."""
        crew_id = uuid4()
        empty_update = CrewUpdate()
        existing_crew = MockCrew(id=crew_id)
        mock_repository.get.return_value = existing_crew

        result = await crew_service.update_with_partial_data(crew_id, empty_update)

        assert result == existing_crew
        mock_repository.update.assert_not_called()
        mock_repository.get.assert_called_once_with(crew_id)

    @pytest.mark.asyncio
    async def test_update_with_partial_data_not_found(
        self, crew_service, mock_repository, sample_crew_update
    ):
        """Test update when crew is not found."""
        crew_id = uuid4()
        mock_repository.update.return_value = None

        result = await crew_service.update_with_partial_data(
            crew_id, sample_crew_update
        )

        assert result is None
        mock_repository.update.assert_called_once()


class TestCrewServiceCreateCrew:
    """Test cases for create_crew method."""

    @pytest.mark.asyncio
    async def test_create_crew_success(
        self, crew_service, mock_repository, sample_crew_create
    ):
        """Test successful crew creation with data processing."""
        created_crew = MockCrew(name=sample_crew_create.name)
        mock_repository.create.return_value = created_crew

        with patch("src.services.catalog.crews.logger") as mock_logger:
            result = await crew_service.create_crew(sample_crew_create)

            assert result == created_crew
            mock_repository.create.assert_called_once()
            call_args = mock_repository.create.call_args[0][0]
            assert call_args["name"] == "New Crew"
            assert call_args["agent_ids"] == ["agent-1", "agent-2"]
            assert call_args["task_ids"] == ["task-1", "task-2"]
            assert len(call_args["nodes"]) == 1
            assert len(call_args["edges"]) == 1

            # Check logging calls
            assert mock_logger.info.call_count >= 4

    @pytest.mark.asyncio
    async def test_create_crew_with_none_lists(self, crew_service, mock_repository):
        """Test crew creation with empty lists (default values)."""
        crew_data = CrewCreate(
            name="Minimal Crew"
            # agent_ids, task_ids, nodes, and edges will default to empty lists
        )
        created_crew = MockCrew(name="Minimal Crew")
        mock_repository.create.return_value = created_crew

        result = await crew_service.create_crew(crew_data)

        assert result == created_crew
        call_args = mock_repository.create.call_args[0][0]
        assert call_args["agent_ids"] == []
        assert call_args["task_ids"] == []
        assert call_args["nodes"] == []
        assert call_args["edges"] == []

    @pytest.mark.asyncio
    async def test_create_crew_with_uuid_ids(self, crew_service, mock_repository):
        """Test crew creation with UUID objects in agent_ids and task_ids."""
        agent_uuid = uuid4()
        task_uuid = uuid4()
        crew_data = CrewCreate(
            name="UUID Crew",
            agent_ids=[str(agent_uuid)],
            task_ids=[str(task_uuid)],
            nodes=[],
            edges=[],
        )
        created_crew = MockCrew(name="UUID Crew")
        mock_repository.create.return_value = created_crew

        result = await crew_service.create_crew(crew_data)

        assert result == created_crew
        call_args = mock_repository.create.call_args[0][0]
        assert call_args["agent_ids"] == [str(agent_uuid)]
        assert call_args["task_ids"] == [str(task_uuid)]

    @pytest.mark.asyncio
    async def test_create_crew_exception_handling(
        self, crew_service, mock_repository, sample_crew_create
    ):
        """Test crew creation exception handling."""
        mock_repository.create.side_effect = Exception("Database error")

        with pytest.raises(Exception, match="Database error"):
            with patch("src.services.catalog.crews.logger") as mock_logger:
                await crew_service.create_crew(sample_crew_create)

                mock_logger.error.assert_called_once()


class TestCrewServiceDelete:
    """Test cases for delete method."""

    @pytest.mark.asyncio
    async def test_delete_success(self, crew_service, mock_repository):
        """Test successful crew deletion."""
        crew_id = uuid4()
        mock_repository.delete.return_value = True

        result = await crew_service.delete(crew_id)

        assert result is True
        mock_repository.delete.assert_called_once_with(crew_id)

    @pytest.mark.asyncio
    async def test_delete_not_found(self, crew_service, mock_repository):
        """Test delete when crew is not found."""
        crew_id = uuid4()
        mock_repository.delete.return_value = False

        result = await crew_service.delete(crew_id)

        assert result is False
        mock_repository.delete.assert_called_once_with(crew_id)


class TestCrewServiceDeleteAll:
    """Test cases for delete_all method."""

    @pytest.mark.asyncio
    async def test_delete_all_success(self, crew_service, mock_repository):
        """Test successful delete all crews."""
        mock_repository.delete_all.return_value = None

        await crew_service.delete_all()

        mock_repository.delete_all.assert_called_once()
