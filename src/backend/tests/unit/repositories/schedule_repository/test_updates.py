"""ScheduleRepository: update, delete, toggling active and recording a run."""

from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from .support import MockSchedule


class TestScheduleRepositoryUpdate:
    """Test cases for update method."""

    @pytest.mark.asyncio
    async def test_update_success(self, schedule_repository, mock_async_session):
        """Test successful schedule update."""
        schedule = MockSchedule(id=1, name="Old Name", cron_expression="0 9 * * *")
        update_data = {"name": "New Name", "description": "Updated description"}

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            result = await schedule_repository.update(1, update_data)

            assert result == schedule
            assert schedule.name == "New Name"
            assert schedule.description == "Updated description"
            mock_async_session.flush.assert_called_once()
            mock_async_session.refresh.assert_called_once_with(schedule)

    @pytest.mark.asyncio
    async def test_update_with_cron_expression(
        self, schedule_repository, mock_async_session
    ):
        """Test update with cron expression recalculates next run time."""
        schedule = MockSchedule(
            id=1, cron_expression="0 9 * * *", last_run_at=datetime.now(timezone.utc)
        )
        update_data = {"cron_expression": "0 12 * * *"}

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            with patch(
                "src.repositories.schedule_repository.calculate_next_run_from_last"
            ) as mock_calc_next:
                new_next_run = datetime.now(timezone.utc)
                mock_calc_next.return_value = new_next_run

                result = await schedule_repository.update(1, update_data)

                assert result == schedule
                assert schedule.cron_expression == "0 12 * * *"
                assert schedule.next_run_at == new_next_run
                mock_calc_next.assert_called_once_with(
                    "0 12 * * *", schedule.last_run_at, None
                )

    @pytest.mark.asyncio
    async def test_update_not_found(self, schedule_repository, mock_async_session):
        """Test update when schedule not found."""
        with patch.object(schedule_repository, "find_by_id", return_value=None):
            result = await schedule_repository.update(999, {"name": "New Name"})

            assert result is None
            mock_async_session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_database_error(self, schedule_repository, mock_async_session):
        """Test update with database error."""
        schedule = MockSchedule(id=1)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            mock_async_session.flush.side_effect = Exception("Update failed")

            with pytest.raises(Exception, match="Update failed"):
                await schedule_repository.update(1, {"name": "New Name"})


class TestScheduleRepositoryDelete:
    """Test cases for delete method."""

    @pytest.mark.asyncio
    async def test_delete_success(self, schedule_repository, mock_async_session):
        """Test successful schedule deletion."""
        schedule = MockSchedule(id=1)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            result = await schedule_repository.delete(1)

            assert result is True
            mock_async_session.delete.assert_called_once_with(schedule)
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_not_found(self, schedule_repository, mock_async_session):
        """Test delete when schedule not found."""
        with patch.object(schedule_repository, "find_by_id", return_value=None):
            result = await schedule_repository.delete(999)

            assert result is False
            mock_async_session.delete.assert_not_called()
            mock_async_session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_database_error(self, schedule_repository, mock_async_session):
        """Test delete with database error."""
        schedule = MockSchedule(id=1)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            mock_async_session.delete.side_effect = Exception("Delete failed")

            with pytest.raises(Exception, match="Delete failed"):
                await schedule_repository.delete(1)


class TestScheduleRepositoryToggleActive:
    """Test cases for toggle_active method."""

    @pytest.mark.asyncio
    async def test_toggle_active_activate(
        self, schedule_repository, mock_async_session
    ):
        """Test toggling schedule from inactive to active."""
        schedule = MockSchedule(
            id=1,
            is_active=False,
            cron_expression="0 9 * * *",
            last_run_at=datetime.now(timezone.utc),
        )

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            with patch(
                "src.repositories.schedule_repository.calculate_next_run_from_last"
            ) as mock_calc_next:
                new_next_run = datetime.now(timezone.utc)
                mock_calc_next.return_value = new_next_run

                result = await schedule_repository.toggle_active(1)

                assert result == schedule
                assert schedule.is_active is True
                assert schedule.next_run_at == new_next_run
                mock_calc_next.assert_called_once_with(
                    schedule.cron_expression, schedule.last_run_at, None
                )
                mock_async_session.flush.assert_called_once()
                mock_async_session.refresh.assert_called_once_with(schedule)

    @pytest.mark.asyncio
    async def test_toggle_active_deactivate(
        self, schedule_repository, mock_async_session
    ):
        """Test toggling schedule from active to inactive."""
        schedule = MockSchedule(id=1, is_active=True)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            with patch(
                "src.repositories.schedule_repository.calculate_next_run_from_last"
            ) as mock_calc_next:
                result = await schedule_repository.toggle_active(1)

                assert result == schedule
                assert schedule.is_active is False
                # Should not recalculate next run time when deactivating
                mock_calc_next.assert_not_called()
                mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_toggle_active_not_found(
        self, schedule_repository, mock_async_session
    ):
        """Test toggle active when schedule not found."""
        with patch.object(schedule_repository, "find_by_id", return_value=None):
            result = await schedule_repository.toggle_active(999)

            assert result is None
            mock_async_session.commit.assert_not_called()


class TestScheduleRepositoryUpdateAfterExecution:
    """Test cases for update_after_execution method."""

    @pytest.mark.asyncio
    async def test_update_after_execution_success(
        self, schedule_repository, mock_async_session
    ):
        """Test successful update after execution."""
        schedule = MockSchedule(id=1, cron_expression="0 9 * * *")
        execution_time = datetime.now(timezone.utc)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            with patch(
                "src.repositories.schedule_repository.calculate_next_run_from_last"
            ) as mock_calc_next:
                new_next_run = datetime.now(timezone.utc)
                mock_calc_next.return_value = new_next_run

                result = await schedule_repository.update_after_execution(
                    1, execution_time
                )

                assert result == schedule
                # The service converts timezone-aware datetime to timezone-naive for database storage
                if (
                    hasattr(execution_time, "tzinfo")
                    and execution_time.tzinfo is not None
                ):
                    expected_time = execution_time.replace(tzinfo=None)
                else:
                    expected_time = execution_time
                assert schedule.last_run_at == expected_time
                assert schedule.next_run_at == new_next_run
                # The service calls calculate_next_run_from_last with timezone-naive datetime
                mock_calc_next.assert_called_once_with(
                    schedule.cron_expression, expected_time, None
                )
                mock_async_session.flush.assert_called_once()
                mock_async_session.refresh.assert_called_once_with(schedule)

    @pytest.mark.asyncio
    async def test_update_after_execution_not_found(
        self, schedule_repository, mock_async_session
    ):
        """Test update after execution when schedule not found."""
        execution_time = datetime.now(timezone.utc)

        with patch.object(schedule_repository, "find_by_id", return_value=None):
            result = await schedule_repository.update_after_execution(
                999, execution_time
            )

            assert result is None
            mock_async_session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_after_execution_database_error(
        self, schedule_repository, mock_async_session
    ):
        """Test update after execution with database error."""
        schedule = MockSchedule(id=1, cron_expression="0 9 * * *")
        execution_time = datetime.now(timezone.utc)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            with patch(
                "src.repositories.schedule_repository.calculate_next_run_from_last"
            ):
                mock_async_session.flush.side_effect = Exception("Update failed")

                with pytest.raises(Exception, match="Update failed"):
                    await schedule_repository.update_after_execution(1, execution_time)
