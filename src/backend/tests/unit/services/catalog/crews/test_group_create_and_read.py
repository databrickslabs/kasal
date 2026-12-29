"""CrewService: creating, finding and getting crews within a group."""

from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from src.core.exceptions import ConflictError
from src.services.catalog.crews import CrewService
from src.utils.user_context import GroupContext

from .support import MockCrew


class TestCrewServiceCreateWithGroup:
    """Test cases for create_with_group method."""

    @pytest.fixture(autouse=True)
    def _referenced_rows_exist(self):
        """The agent/task reference check has its own tests (test_references)."""
        with (
            patch("src.services.catalog.crews.require_agents", AsyncMock()),
            patch("src.services.catalog.crews.require_tasks", AsyncMock()),
        ):
            yield

    @pytest.mark.asyncio
    async def test_create_with_group_success(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """Test successful crew creation with group context."""
        created_crew = MockCrew(
            name=sample_crew_create.name,
            group_id=sample_group_context.primary_group_id,
            created_by_email=sample_group_context.group_email,
        )
        mock_repository.find_by_name_and_group.return_value = None  # No duplicate
        mock_repository.create.return_value = created_crew

        with patch("src.services.catalog.crews.logger") as mock_logger:
            result = await crew_service.create_with_group(
                sample_crew_create, sample_group_context
            )

            assert result == created_crew
            mock_repository.create.assert_called_once()
            call_args = mock_repository.create.call_args[0][0]
            assert (
                call_args["group_id"] == "group-123"
            )  # Should use primary_group_id property
            assert call_args["created_by_email"] == "test@example.com"
            assert call_args["name"] == "New Crew"

            # Check logging
            assert mock_logger.info.call_count >= 4

    @pytest.mark.asyncio
    async def test_create_with_group_duplicate_name(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """Test that creating a crew with a duplicate name raises ConflictError."""
        existing_crew = MockCrew(name=sample_crew_create.name, group_id="group-123")
        mock_repository.find_by_name_and_group.return_value = existing_crew

        with pytest.raises(ConflictError) as exc_info:
            await crew_service.create_with_group(
                sample_crew_create, sample_group_context
            )

        assert exc_info.value.status_code == 409
        assert "already exists" in str(exc_info.value.detail)
        mock_repository.create.assert_not_called()

    @pytest.mark.asyncio
    async def test_create_with_group_unique_name(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """Test that creating a crew with a unique name succeeds."""
        mock_repository.find_by_name_and_group.return_value = None
        created_crew = MockCrew(name=sample_crew_create.name, group_id="group-123")
        mock_repository.create.return_value = created_crew

        result = await crew_service.create_with_group(
            sample_crew_create, sample_group_context
        )

        assert result == created_crew
        mock_repository.find_by_name_and_group.assert_called_once_with(
            sample_crew_create.name, ["group-123"]
        )

    @pytest.mark.asyncio
    async def test_create_with_group_exception_handling(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """Test create with group exception handling."""
        mock_repository.find_by_name_and_group.return_value = None
        mock_repository.create.side_effect = Exception("Group creation error")

        with pytest.raises(Exception, match="Group creation error"):
            with patch("src.services.catalog.crews.logger") as mock_logger:
                await crew_service.create_with_group(
                    sample_crew_create, sample_group_context
                )

                mock_logger.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_with_group_no_existing_creates(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """When no crew with the same name exists, the create path runs and sets created_by_email."""
        mock_repository.find_by_name_and_group.return_value = None
        created_crew = MockCrew(name=sample_crew_create.name, group_id="group-123")
        mock_repository.create.return_value = created_crew

        result = await crew_service.create_with_group(
            sample_crew_create, sample_group_context, overwrite=True
        )

        assert result == created_crew
        mock_repository.create.assert_called_once()
        mock_repository.update.assert_not_called()
        call_args = mock_repository.create.call_args[0][0]
        assert call_args["group_id"] == "group-123"
        assert call_args["created_by_email"] == "test@example.com"

    @pytest.mark.asyncio
    async def test_create_with_group_existing_no_overwrite_conflict(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """Existing crew + overwrite=False raises ConflictError and never writes."""
        existing_crew = MockCrew(name=sample_crew_create.name, group_id="group-123")
        mock_repository.find_by_name_and_group.return_value = existing_crew

        with pytest.raises(ConflictError) as exc_info:
            await crew_service.create_with_group(
                sample_crew_create, sample_group_context, overwrite=False
            )

        assert exc_info.value.status_code == 409
        assert "already exists" in str(exc_info.value.detail)
        mock_repository.create.assert_not_called()
        mock_repository.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_create_with_group_existing_overwrite_updates(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """Existing crew + overwrite=True updates the existing crew, preserving its id.

        The update path must NOT call create and must NOT set created_by_email.
        """
        existing_id = uuid4()
        existing_crew = MockCrew(
            id=existing_id,
            name=sample_crew_create.name,
            group_id="group-123",
            created_by_email="original@example.com",
        )
        updated_crew = MockCrew(
            id=existing_id,
            name=sample_crew_create.name,
            group_id="group-123",
            created_by_email="original@example.com",
        )
        mock_repository.find_by_name_and_group.return_value = existing_crew
        mock_repository.update.return_value = updated_crew

        result = await crew_service.create_with_group(
            sample_crew_create, sample_group_context, overwrite=True
        )

        assert result == updated_crew
        mock_repository.update.assert_called_once()
        # Update is called with the existing crew's id (preserved)
        update_args = mock_repository.update.call_args[0]
        assert update_args[0] == existing_id
        # created_by_email must NOT be set on overwrite
        assert "created_by_email" not in update_args[1]
        assert update_args[1]["group_id"] == "group-123"
        mock_repository.create.assert_not_called()

    @pytest.mark.asyncio
    async def test_create_with_group_overwrite_update_returns_none_falls_back(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_create,
        sample_group_context,
    ):
        """overwrite=True where repository.update returns None falls back to the existing crew."""
        existing_id = uuid4()
        existing_crew = MockCrew(
            id=existing_id, name=sample_crew_create.name, group_id="group-123"
        )
        mock_repository.find_by_name_and_group.return_value = existing_crew
        mock_repository.update.return_value = None

        result = await crew_service.create_with_group(
            sample_crew_create, sample_group_context, overwrite=True
        )

        assert result == existing_crew
        mock_repository.update.assert_called_once()
        mock_repository.create.assert_not_called()


class TestCrewServiceFindByGroup:
    """Test cases for find_by_group method."""

    @pytest.mark.asyncio
    async def test_find_by_group_success(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test successful find crews by group."""
        crews = [
            MockCrew(id=uuid4(), group_id="group-123"),
            MockCrew(id=uuid4(), group_id="group-123"),
            MockCrew(id=uuid4(), group_id="group-456"),
        ]
        mock_repository.find_by_group.return_value = crews

        result = await crew_service.find_by_group(sample_group_context)

        assert result == crews
        mock_repository.find_by_group.assert_called_once_with(["group-123"])

    @pytest.mark.asyncio
    async def test_find_by_group_empty_group_context(self, crew_service: CrewService):
        """Test find by group with empty group IDs."""
        empty_context = GroupContext(
            group_ids=[],
            group_email="test@example.com",
            email_domain="example.com",
            user_id="user-123",
        )

        result = await crew_service.find_by_group(empty_context)

        assert result == []

    @pytest.mark.asyncio
    async def test_find_by_group_no_crews(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test find by group when no crews exist for the group."""
        mock_repository.find_by_group.return_value = []

        result = await crew_service.find_by_group(sample_group_context)

        assert result == []
        mock_repository.find_by_group.assert_called_once_with(["group-123"])


class TestCrewServiceGetByGroup:
    """Test cases for get_by_group method."""

    @pytest.mark.asyncio
    async def test_get_by_group_success(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test successful get crew by group."""
        crew_id = uuid4()
        crew = MockCrew(id=crew_id, group_id="group-123")
        mock_repository.get_by_group.return_value = crew

        result = await crew_service.get_by_group(crew_id, sample_group_context)

        assert result == crew
        mock_repository.get_by_group.assert_called_once_with(crew_id, ["group-123"])

    @pytest.mark.asyncio
    async def test_get_by_group_empty_group_context(self, crew_service: CrewService):
        """Test get by group with empty group IDs."""
        crew_id = uuid4()
        empty_context = GroupContext(
            group_ids=[],
            group_email="test@example.com",
            email_domain="example.com",
            user_id="user-123",
        )

        result = await crew_service.get_by_group(crew_id, empty_context)

        assert result is None

    @pytest.mark.asyncio
    async def test_get_by_group_not_found(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test get by group when crew not found or doesn't belong to group."""
        crew_id = uuid4()
        mock_repository.get_by_group.return_value = None

        result = await crew_service.get_by_group(crew_id, sample_group_context)

        assert result is None
        mock_repository.get_by_group.assert_called_once_with(crew_id, ["group-123"])
