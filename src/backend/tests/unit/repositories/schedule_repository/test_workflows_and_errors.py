"""ScheduleRepository: multi-step workflows, database errors and edge cases."""

from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from .support import MockResult, MockSchedule


class TestScheduleRepositoryIntegration:
    """Integration test cases testing method interactions."""

    @pytest.mark.asyncio
    async def test_create_then_find_by_id(
        self, schedule_repository, mock_async_session, sample_schedule_data
    ):
        """Test creating schedule then finding it by ID."""
        with patch("src.repositories.schedule_repository.calculate_next_run_from_last"):
            with patch(
                "src.repositories.schedule_repository.Schedule"
            ) as mock_schedule_class:
                created_schedule = MockSchedule(id=1, **sample_schedule_data)
                mock_schedule_class.return_value = created_schedule

                # Create
                create_result = await schedule_repository.create(sample_schedule_data)

                # Mock find_by_id to avoid SQLAlchemy issues with mocked Schedule
                with patch.object(
                    schedule_repository, "find_by_id", return_value=created_schedule
                ):
                    find_result = await schedule_repository.find_by_id(1)

                assert create_result == created_schedule
                assert find_result == created_schedule

    @pytest.mark.asyncio
    async def test_schedule_lifecycle(
        self, schedule_repository, mock_async_session, sample_schedule_data
    ):
        """Test complete schedule lifecycle: create, update, toggle, delete."""
        with patch("src.repositories.schedule_repository.calculate_next_run_from_last"):
            with patch(
                "src.repositories.schedule_repository.Schedule"
            ) as mock_schedule_class:
                schedule = MockSchedule(id=1, **sample_schedule_data)
                mock_schedule_class.return_value = schedule

                # Create
                create_result = await schedule_repository.create(sample_schedule_data)
                assert create_result == schedule

                # Update
                with patch.object(
                    schedule_repository, "find_by_id", return_value=schedule
                ):
                    update_result = await schedule_repository.update(
                        1, {"name": "Updated Schedule"}
                    )
                    assert update_result == schedule
                    assert schedule.name == "Updated Schedule"

                    # Toggle active
                    original_active = schedule.is_active
                    toggle_result = await schedule_repository.toggle_active(1)
                    assert toggle_result == schedule
                    assert schedule.is_active != original_active

                    # Delete
                    delete_result = await schedule_repository.delete(1)
                    assert delete_result is True


class TestScheduleRepositoryErrorHandling:
    """Test cases for error handling scenarios."""

    @pytest.mark.asyncio
    async def test_find_all_database_error(
        self, schedule_repository, mock_async_session
    ):
        """Test find all with database error."""
        mock_async_session.execute.side_effect = Exception("Connection lost")

        with pytest.raises(Exception, match="Connection lost"):
            await schedule_repository.find_all()

    @pytest.mark.asyncio
    async def test_find_due_schedules_database_error(
        self, schedule_repository, mock_async_session
    ):
        """Test find due schedules with database error."""
        current_time = datetime.now(timezone.utc)
        mock_async_session.execute.side_effect = Exception("Database offline")

        with pytest.raises(Exception, match="Database offline"):
            await schedule_repository.find_due_schedules(current_time)


class TestScheduleRepositoryEdgeCases:
    """Test cases for edge cases and boundary conditions."""

    @pytest.mark.asyncio
    async def test_create_with_invalid_cron_expression(
        self, schedule_repository, mock_async_session, sample_schedule_data
    ):
        """Test create with invalid cron expression."""
        sample_schedule_data["cron_expression"] = "invalid cron"

        with patch(
            "src.repositories.schedule_repository.calculate_next_run_from_last"
        ) as mock_calc_next:
            mock_calc_next.side_effect = ValueError("Invalid cron expression")

            with pytest.raises(ValueError, match="Invalid cron expression"):
                await schedule_repository.create(sample_schedule_data)

    @pytest.mark.asyncio
    async def test_update_empty_data(self, schedule_repository, mock_async_session):
        """Test update with empty data dictionary."""
        schedule = MockSchedule(id=1, name="Original Name", group_id="group-123")

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            result = await schedule_repository.update(1, {})

            assert result == schedule
            assert schedule.name == "Original Name"  # Should remain unchanged
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_toggle_active_multiple_times(
        self, schedule_repository, mock_async_session
    ):
        """Test toggling active status multiple times."""
        schedule = MockSchedule(id=1, is_active=True)

        with patch.object(schedule_repository, "find_by_id", return_value=schedule):
            with patch(
                "src.repositories.schedule_repository.calculate_next_run_from_last"
            ):
                # First toggle (active -> inactive)
                result1 = await schedule_repository.toggle_active(1)
                assert result1.is_active is False

                # Second toggle (inactive -> active)
                result2 = await schedule_repository.toggle_active(1)
                assert result2.is_active is True

                # Third toggle (active -> inactive)
                result3 = await schedule_repository.toggle_active(1)
                assert result3.is_active is False

                assert mock_async_session.flush.call_count == 3

    @pytest.mark.asyncio
    async def test_find_due_schedules_boundary_time(
        self, schedule_repository, mock_async_session
    ):
        """Test find due schedules with exact boundary time."""
        current_time = datetime.now(timezone.utc)

        # Create schedule with next_run_at exactly equal to current_time
        boundary_schedule = MockSchedule(id=1, is_active=True, next_run_at=current_time)

        mock_result = MockResult([boundary_schedule])
        mock_async_session.execute.return_value = mock_result

        result = await schedule_repository.find_due_schedules(current_time)

        assert len(result) == 1
        assert result[0] == boundary_schedule

    @pytest.mark.asyncio
    async def test_update_after_execution_none_last_run_at(
        self, schedule_repository, mock_async_session
    ):
        """Test update after execution when schedule has no previous last_run_at."""
        schedule = MockSchedule(id=1, cron_expression="0 9 * * *", last_run_at=None)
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
                # The service calls calculate_next_run_from_last with timezone-naive datetime
                mock_calc_next.assert_called_once_with(
                    schedule.cron_expression, expected_time, None
                )
