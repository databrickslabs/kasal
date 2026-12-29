"""CrewService: updating and deleting crews within a group."""

from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from src.core.exceptions import ConflictError
from src.schemas.crew import CrewUpdate
from src.services.catalog.crews import CrewService
from src.utils.user_context import GroupContext

from .support import MockCrew


class TestCrewServiceUpdateWithPartialDataByGroup:
    """Test cases for update_with_partial_data_by_group method."""

    @pytest.mark.asyncio
    async def test_update_with_partial_data_by_group_success(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_update,
        sample_group_context,
    ):
        """Test successful partial update by group."""
        crew_id = uuid4()
        existing_crew = MockCrew(id=crew_id, group_id="group-123")
        updated_crew = MockCrew(
            id=crew_id, name=sample_crew_update.name, group_id="group-123"
        )

        mock_repository.get_by_group.return_value = existing_crew
        mock_repository.find_by_name_and_group.return_value = None  # No duplicate
        mock_repository.update.return_value = updated_crew

        result = await crew_service.update_with_partial_data_by_group(
            crew_id, sample_crew_update, sample_group_context
        )

        assert result == updated_crew
        mock_repository.get_by_group.assert_called_once_with(crew_id, ["group-123"])
        mock_repository.update.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_with_partial_data_by_group_empty_context(
        self, crew_service: CrewService, sample_crew_update
    ):
        """Test update by group with empty group context."""
        crew_id = uuid4()
        empty_context = GroupContext(
            group_ids=[],
            group_email="test@example.com",
            email_domain="example.com",
            user_id="user-123",
        )

        result = await crew_service.update_with_partial_data_by_group(
            crew_id, sample_crew_update, empty_context
        )

        assert result is None

    @pytest.mark.asyncio
    async def test_update_with_partial_data_by_group_not_found(
        self,
        crew_service: CrewService,
        mock_repository,
        sample_crew_update,
        sample_group_context,
    ):
        """Test update by group when crew not found."""
        crew_id = uuid4()
        mock_repository.get_by_group.return_value = None

        result = await crew_service.update_with_partial_data_by_group(
            crew_id, sample_crew_update, sample_group_context
        )

        assert result is None
        mock_repository.get_by_group.assert_called_once_with(crew_id, ["group-123"])
        mock_repository.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_with_partial_data_by_group_no_fields(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test update by group with no fields to update."""
        crew_id = uuid4()
        existing_crew = MockCrew(id=crew_id, group_id="group-123")
        empty_update = CrewUpdate()

        mock_repository.get_by_group.return_value = existing_crew

        result = await crew_service.update_with_partial_data_by_group(
            crew_id, empty_update, sample_group_context
        )

        assert result == existing_crew
        mock_repository.get_by_group.assert_called_once_with(crew_id, ["group-123"])
        mock_repository.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_with_partial_data_by_group_duplicate_name(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test that updating a crew to a name that already exists raises ConflictError."""
        crew_id = uuid4()
        existing_crew = MockCrew(id=crew_id, name="Original Name", group_id="group-123")
        duplicate_crew = MockCrew(name="Taken Name", group_id="group-123")

        mock_repository.get_by_group.return_value = existing_crew
        mock_repository.find_by_name_and_group.return_value = duplicate_crew

        update_data = CrewUpdate(name="Taken Name")

        with pytest.raises(ConflictError) as exc_info:
            await crew_service.update_with_partial_data_by_group(
                crew_id, update_data, sample_group_context
            )

        assert exc_info.value.status_code == 409
        assert "already exists" in str(exc_info.value.detail)
        mock_repository.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_with_partial_data_by_group_same_name_ok(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test that updating a crew with the same name does not trigger conflict."""
        crew_id = uuid4()
        existing_crew = MockCrew(id=crew_id, name="Same Name", group_id="group-123")
        updated_crew = MockCrew(id=crew_id, name="Same Name", group_id="group-123")

        mock_repository.get_by_group.return_value = existing_crew
        mock_repository.update.return_value = updated_crew

        update_data = CrewUpdate(name="Same Name")

        result = await crew_service.update_with_partial_data_by_group(
            crew_id, update_data, sample_group_context
        )

        assert result == updated_crew
        # find_by_name_and_group should NOT be called since name didn't change
        mock_repository.find_by_name_and_group.assert_not_called()


class TestCrewServiceDeleteByGroup:
    """Test cases for delete_by_group method."""

    @pytest.mark.asyncio
    async def test_delete_by_group_success(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test successful delete by group."""
        crew_id = uuid4()
        mock_repository.delete_by_group.return_value = True

        result = await crew_service.delete_by_group(crew_id, sample_group_context)

        assert result is True
        mock_repository.delete_by_group.assert_called_once_with(crew_id, ["group-123"])

    @pytest.mark.asyncio
    async def test_deleting_a_crew_withdraws_its_publication(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """A publication outlives the crew it names unless this removes it, and
        the registry is what the MCP tool list, the A2A card and the chat route
        catalogue all read — one workspace was advertising nine MCP tools for
        crews that had been deleted."""
        crew_id = uuid4()
        mock_repository.delete_by_group.return_value = True

        with patch(
            "src.services.publications.cleanup.withdraw_entities",
            new=AsyncMock(return_value=1),
        ) as withdraw:
            await crew_service.delete_by_group(crew_id, sample_group_context)

        assert withdraw.await_args.args[1] == "crew"
        assert withdraw.await_args.args[2] == [crew_id]
        assert withdraw.await_args.args[3] == ["group-123"]

    @pytest.mark.asyncio
    async def test_a_crew_that_was_not_deleted_is_not_unpublished(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Deleting someone else's crew returns False and must not reach into
        the registry: the publication belongs to a crew that still exists."""
        mock_repository.delete_by_group.return_value = False

        with patch(
            "src.services.publications.cleanup.withdraw_entities",
            new=AsyncMock(return_value=0),
        ) as withdraw:
            result = await crew_service.delete_by_group(uuid4(), sample_group_context)

        assert result is False
        withdraw.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_failed_unpublish_does_not_fail_the_deletion(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """The crew IS gone by the time this runs; reporting a deletion that
        happened as a failure would be worse than a stale registry row, which
        the catalogue drops on read anyway."""
        mock_repository.delete_by_group.return_value = True

        with patch(
            "src.services.publications.cleanup.withdraw_entities",
            new=AsyncMock(side_effect=RuntimeError("registry down")),
        ):
            result = await crew_service.delete_by_group(uuid4(), sample_group_context)

        assert result is True

    @pytest.mark.asyncio
    async def test_delete_by_group_empty_context(self, crew_service: CrewService):
        """Test delete by group with empty group context."""
        crew_id = uuid4()
        empty_context = GroupContext(
            group_ids=[],
            group_email="test@example.com",
            email_domain="example.com",
            user_id="user-123",
        )

        result = await crew_service.delete_by_group(crew_id, empty_context)

        assert result is False

    @pytest.mark.asyncio
    async def test_delete_by_group_not_found(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test delete by group when crew not found or doesn't belong to group."""
        crew_id = uuid4()
        mock_repository.delete_by_group.return_value = False

        result = await crew_service.delete_by_group(crew_id, sample_group_context)

        assert result is False
        mock_repository.delete_by_group.assert_called_once_with(crew_id, ["group-123"])


class TestCrewServiceDeleteAllByGroup:
    """Test cases for delete_all_by_group method."""

    @pytest.mark.asyncio
    async def test_delete_all_by_group_success(
        self, crew_service: CrewService, mock_repository, sample_group_context
    ):
        """Test successful delete all by group."""
        mock_repository.delete_all_by_group.return_value = None

        await crew_service.delete_all_by_group(sample_group_context)

        mock_repository.delete_all_by_group.assert_called_once_with(["group-123"])

    @pytest.mark.asyncio
    async def test_delete_all_by_group_empty_context(
        self, crew_service: CrewService, mock_repository
    ):
        """Test delete all by group with empty group context."""
        empty_context = GroupContext(
            group_ids=[],
            group_email="test@example.com",
            email_domain="example.com",
            user_id="user-123",
        )

        await crew_service.delete_all_by_group(empty_context)

        mock_repository.delete_all_by_group.assert_not_called()
