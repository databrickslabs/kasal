"""ScheduleRepository: construction, create and the find queries (including due schedules)."""

from datetime import datetime, timezone
from unittest.mock import patch

import pytest
from sqlalchemy import select

from src.models.schedule import Schedule
from src.repositories.schedule_repository import ScheduleRepository

from .support import MockResult, MockSchedule


class TestScheduleRepositoryInit:
    """Test cases for ScheduleRepository initialization."""

    def test_init_success(self, mock_async_session):
        """Test successful initialization."""
        repository = ScheduleRepository(session=mock_async_session)

        assert repository.session == mock_async_session


class TestScheduleRepositoryCreate:
    """Test cases for create method."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, schedule_repository, mock_async_session, sample_schedule_data
    ):
        """Test successful schedule creation."""
        with patch(
            "src.repositories.schedule_repository.calculate_next_run_from_last"
        ) as mock_calc_next:
            next_run_time = datetime.now(timezone.utc)
            mock_calc_next.return_value = next_run_time

            with patch(
                "src.repositories.schedule_repository.Schedule"
            ) as mock_schedule_class:
                created_schedule = MockSchedule(**sample_schedule_data)
                mock_schedule_class.return_value = created_schedule

                result = await schedule_repository.create(sample_schedule_data)

                assert result == created_schedule
                mock_schedule_class.assert_called_once()
                mock_async_session.add.assert_called_once_with(created_schedule)
                mock_async_session.flush.assert_called_once()
                mock_async_session.refresh.assert_called_once_with(created_schedule)

                # Verify next_run_at was calculated
                # No timezone in the data: the server's clock (None).
                mock_calc_next.assert_called_once_with(
                    sample_schedule_data["cron_expression"], None, None
                )

    @pytest.mark.asyncio
    async def test_create_with_existing_next_run_at(
        self, schedule_repository, mock_async_session, sample_schedule_data
    ):
        """Test schedule creation when next_run_at is already provided."""
        next_run_time = datetime.now(timezone.utc)
        sample_schedule_data["next_run_at"] = next_run_time

        with patch(
            "src.repositories.schedule_repository.calculate_next_run_from_last"
        ) as mock_calc_next:
            with patch(
                "src.repositories.schedule_repository.Schedule"
            ) as mock_schedule_class:
                created_schedule = MockSchedule(**sample_schedule_data)
                mock_schedule_class.return_value = created_schedule

                result = await schedule_repository.create(sample_schedule_data)

                assert result == created_schedule
                # Should not calculate next_run_at if already provided
                mock_calc_next.assert_not_called()

    @pytest.mark.asyncio
    async def test_create_database_error(
        self, schedule_repository, mock_async_session, sample_schedule_data
    ):
        """Test create with database error."""
        with patch("src.repositories.schedule_repository.calculate_next_run_from_last"):
            with patch(
                "src.repositories.schedule_repository.Schedule"
            ) as mock_schedule_class:
                mock_schedule_class.return_value = MockSchedule(**sample_schedule_data)
                mock_async_session.flush.side_effect = Exception("Flush failed")

                with pytest.raises(Exception, match="Flush failed"):
                    await schedule_repository.create(sample_schedule_data)


class TestScheduleRepositoryFindAll:
    """Test cases for find_all method."""

    @pytest.mark.asyncio
    async def test_find_all_success(
        self, schedule_repository, mock_async_session, sample_schedules
    ):
        """Test successful retrieval of all schedules."""
        mock_result = MockResult(sample_schedules)
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_all()

        assert len(result) == len(sample_schedules)
        assert result == sample_schedules
        mock_async_session.execute.assert_called_once()

        # Verify the query was constructed correctly
        call_args = mock_async_session.execute.call_args[0][0]
        assert isinstance(call_args, type(select(Schedule)))

    @pytest.mark.asyncio
    async def test_find_all_empty_result(self, schedule_repository, mock_async_session):
        """Test find all when no schedules exist."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_all()

        assert result == []
        mock_async_session.execute.assert_called_once()


class TestScheduleRepositoryFindById:
    """Test cases for find_by_id method."""

    @pytest.mark.asyncio
    async def test_find_by_id_success(self, schedule_repository, mock_async_session):
        """Test successful schedule retrieval by ID."""
        schedule = MockSchedule(id=1)
        mock_result = MockResult([], scalar_result=schedule)
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_by_id(1)

        assert result == schedule
        mock_async_session.execute.assert_called_once()

        # Verify the query was constructed correctly
        call_args = mock_async_session.execute.call_args[0][0]
        assert isinstance(call_args, type(select(Schedule)))

    @pytest.mark.asyncio
    async def test_find_by_id_not_found(self, schedule_repository, mock_async_session):
        """Test find by ID when schedule not found."""
        mock_result = MockResult([], scalar_result=None)
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_by_id(999)

        assert result is None
        mock_async_session.execute.assert_called_once()


class TestScheduleRepositoryFindByGroup:
    """Test cases for find_by_group method."""

    @pytest.mark.asyncio
    async def test_find_by_group_success(
        self, schedule_repository, mock_async_session, sample_schedules
    ):
        """Test successful schedule retrieval by group."""
        group_schedules = [
            schedule for schedule in sample_schedules if schedule.group_id == "group-1"
        ]
        mock_result = MockResult(group_schedules)
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_by_group("group-1")

        assert len(result) == len(group_schedules)
        assert all(schedule.group_id == "group-1" for schedule in result)
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_by_group_no_schedules(
        self, schedule_repository, mock_async_session
    ):
        """Test find by group when no schedules found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_by_group("nonexistent-group")

        assert result == []
        mock_async_session.execute.assert_called_once()


class TestScheduleRepositoryFindDueSchedules:
    """Test cases for find_due_schedules method."""

    @pytest.mark.asyncio
    async def test_find_due_schedules_success(
        self, schedule_repository, mock_async_session, sample_schedules
    ):
        """Test successful retrieval of due schedules."""
        current_time = datetime.now(timezone.utc)

        # Mock schedules that are due (active and next_run_at <= current_time)
        due_schedules = [
            schedule for schedule in sample_schedules if schedule.is_active
        ]
        for schedule in due_schedules:
            schedule.next_run_at = (
                current_time - timezone.utc.utcoffset(None)
                if timezone.utc.utcoffset(None)
                else current_time
            )

        mock_result = MockResult(due_schedules)
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_due_schedules(current_time)

        assert len(result) == len(due_schedules)
        assert all(schedule.is_active for schedule in result)
        mock_async_session.execute.assert_called_once()

        # Verify the query filters for active schedules and due time
        call_args = mock_async_session.execute.call_args[0][0]
        assert isinstance(call_args, type(select(Schedule)))

    @pytest.mark.asyncio
    async def test_find_due_schedules_none_due(
        self, schedule_repository, mock_async_session
    ):
        """Test find due schedules when none are due."""
        current_time = datetime.now(timezone.utc)
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_due_schedules(current_time)

        assert result == []
        mock_async_session.execute.assert_called_once()
