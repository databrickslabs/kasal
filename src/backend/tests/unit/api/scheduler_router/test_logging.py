"""Scheduler router: the log lines each endpoint writes on success and failure."""

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from .support import MockScheduleListResponse, MockScheduleResponse


class TestLoggingCoverage:
    """Test cases to ensure logging statements are covered."""

    @pytest.fixture
    def mock_logger(self):
        """Mock the logger to test logging calls."""
        from unittest.mock import patch

        with patch("src.api.scheduler_router.logger") as mock_log:
            yield mock_log

    def test_create_schedule_logging(
        self,
        client,
        mock_scheduler_service,
        mock_group_context,
        sample_schedule_create,
        mock_logger,
    ):
        """Test logging in create_schedule endpoint."""
        created_schedule = MockScheduleResponse()
        mock_scheduler_service.create_schedule.return_value = created_schedule

        response = client.post("/schedules", json=sample_schedule_create.model_dump())

        assert response.status_code == 201
        # Verify logging calls were made
        assert (
            mock_logger.info.call_count >= 2
        )  # Should have info logs for creation start and success
        mock_logger.info.assert_any_call(
            f"Creating schedule: {sample_schedule_create.name} with cron expression: {sample_schedule_create.cron_expression}"
        )
        mock_logger.info.assert_any_call(
            f"Created schedule with ID {created_schedule.id}"
        )

    def test_create_schedule_from_execution_logging(
        self,
        client,
        mock_scheduler_service,
        mock_group_context,
        sample_schedule_from_execution,
        mock_logger,
    ):
        """Test logging in create_schedule_from_execution endpoint."""
        created_schedule = MockScheduleResponse(name="Schedule from Execution")
        mock_scheduler_service.create_schedule_from_execution.return_value = (
            created_schedule
        )

        response = client.post(
            "/schedules/from-execution",
            json=sample_schedule_from_execution.model_dump(),
        )

        assert response.status_code == 201
        # Verify logging calls were made
        assert mock_logger.info.call_count >= 2
        mock_logger.info.assert_any_call(
            f"Creating schedule from execution {sample_schedule_from_execution.execution_id}: {sample_schedule_from_execution.name}"
        )
        mock_logger.info.assert_any_call(
            f"Created schedule with ID {created_schedule.id} from execution {sample_schedule_from_execution.execution_id}"
        )

    def test_list_schedules_logging(
        self, client, mock_scheduler_service, mock_group_context, mock_logger
    ):
        """Test logging in list_schedules endpoint."""
        schedules = [MockScheduleResponse(id=1), MockScheduleResponse(id=2)]
        schedule_list = MockScheduleListResponse(schedules=schedules, count=2)
        mock_scheduler_service.get_all_schedules.return_value = schedule_list

        response = client.get("/schedules")

        assert response.status_code == 200
        # Verify logging calls were made
        mock_logger.info.assert_any_call("Listing all schedules")
        mock_logger.info.assert_any_call(f"Found {schedule_list.count} schedules")

    def test_toggle_schedule_logging(self, client, mock_scheduler_service, mock_logger):
        """Test logging in toggle_schedule endpoint."""
        toggled_schedule = MockScheduleResponse(is_active=False)
        mock_scheduler_service.toggle_schedule_with_group_check.return_value = (
            toggled_schedule
        )

        response = client.post("/schedules/1/toggle")

        assert response.status_code == 200
        # Verify logging calls were made
        mock_logger.info.assert_any_call("Toggling schedule with ID 1")
        mock_logger.info.assert_any_call("Toggled schedule with ID 1, now disabled")

    def test_get_all_jobs_exception_propagation(self, mock_logger, mock_group_context):
        """Test that exceptions propagate from get_all_jobs function."""
        import asyncio

        import pytest

        from src.api.scheduler_router import get_all_jobs

        mock_service = AsyncMock()
        mock_service.get_all_jobs_for_group.side_effect = Exception("Database error")

        async def test_propagation():
            with pytest.raises(Exception, match="Database error"):
                await get_all_jobs(mock_service, group_context=mock_group_context)

        asyncio.run(test_propagation())

    def test_create_job_exception_propagation(
        self, sample_job_create, mock_logger, mock_group_context
    ):
        """Test that exceptions propagate from create_job function."""
        import asyncio

        import pytest

        from src.api.scheduler_router import create_job

        mock_service = AsyncMock()
        mock_service.create_job_with_group.side_effect = Exception("Database error")

        async def test_propagation():
            with pytest.raises(Exception, match="Database error"):
                await create_job(
                    sample_job_create, mock_service, group_context=mock_group_context
                )

        asyncio.run(test_propagation())

    def test_update_job_exception_propagation(
        self, sample_job_update, mock_logger, mock_group_context
    ):
        """Test that exceptions propagate from update_job function."""
        import asyncio

        import pytest

        from src.api.scheduler_router import update_job

        mock_service = AsyncMock()
        mock_service.update_job_with_group_check.side_effect = Exception(
            "Database error"
        )

        async def test_propagation():
            with pytest.raises(Exception, match="Database error"):
                await update_job(
                    1, sample_job_update, mock_service, group_context=mock_group_context
                )

        asyncio.run(test_propagation())

    def test_get_schedule_logging(self, client, mock_scheduler_service, mock_logger):
        """Test logging in get_schedule endpoint."""
        schedule = MockScheduleResponse()
        mock_scheduler_service.get_schedule_by_id_with_group_check.return_value = (
            schedule
        )

        response = client.get("/schedules/1")

        assert response.status_code == 200
        # Verify logging calls were made
        mock_logger.info.assert_any_call("Getting schedule with ID 1")
        mock_logger.info.assert_any_call("Retrieved schedule with ID 1")

    def test_update_schedule_logging(
        self, client, mock_scheduler_service, sample_schedule_update, mock_logger
    ):
        """Test logging in update_schedule endpoint."""
        updated_schedule = MockScheduleResponse(name="Updated Schedule")
        mock_scheduler_service.update_schedule_with_group_check.return_value = (
            updated_schedule
        )

        response = client.put("/schedules/1", json=sample_schedule_update.model_dump())

        assert response.status_code == 200
        # Verify logging calls were made
        mock_logger.info.assert_any_call("Updating schedule with ID 1")
        mock_logger.info.assert_any_call("Updated schedule with ID 1")

    def test_delete_schedule_logging(self, client, mock_scheduler_service, mock_logger):
        """Test logging in delete_schedule endpoint."""
        mock_scheduler_service.delete_schedule_with_group_check.return_value = {
            "message": "Schedule deleted successfully"
        }

        response = client.delete("/schedules/1")

        assert response.status_code == 200
        # Verify logging calls were made
        mock_logger.info.assert_any_call("Deleting schedule with ID 1")
        mock_logger.info.assert_any_call("Deleted schedule with ID 1")

    def test_schedule_http_exception_passthrough(
        self, client, mock_scheduler_service, sample_schedule_create, mock_logger
    ):
        """Test HTTPException is passed through in schedule creation."""
        mock_scheduler_service.create_schedule.side_effect = HTTPException(
            status_code=400, detail="Invalid cron expression"
        )

        response = client.post("/schedules", json=sample_schedule_create.model_dump())

        assert response.status_code == 400
        assert "Invalid cron expression" in response.json()["detail"]

    def test_schedule_from_execution_http_exception_passthrough(
        self,
        client,
        mock_scheduler_service,
        sample_schedule_from_execution,
        mock_logger,
    ):
        """Test HTTPException is passed through in schedule creation from execution."""
        mock_scheduler_service.create_schedule_from_execution.side_effect = (
            HTTPException(status_code=404, detail="Execution not found")
        )

        response = client.post(
            "/schedules/from-execution",
            json=sample_schedule_from_execution.model_dump(),
        )

        assert response.status_code == 404
        assert "Execution not found" in response.json()["detail"]

    def test_get_schedule_http_exception_passthrough(
        self, client, mock_scheduler_service, mock_logger
    ):
        """Test HTTPException is passed through in get_schedule."""
        mock_scheduler_service.get_schedule_by_id_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.get("/schedules/999")

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]

    def test_update_schedule_http_exception_passthrough(
        self, client, mock_scheduler_service, sample_schedule_update, mock_logger
    ):
        """Test HTTPException is passed through in update_schedule."""
        mock_scheduler_service.update_schedule_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.put(
            "/schedules/999", json=sample_schedule_update.model_dump()
        )

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]

    def test_delete_schedule_http_exception_passthrough(
        self, client, mock_scheduler_service, mock_logger
    ):
        """Test HTTPException is passed through in delete_schedule."""
        mock_scheduler_service.delete_schedule_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.delete("/schedules/999")

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]

    def test_toggle_schedule_http_exception_passthrough(
        self, client, mock_scheduler_service, mock_logger
    ):
        """Test HTTPException is passed through in toggle_schedule."""
        mock_scheduler_service.toggle_schedule_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.post("/schedules/999/toggle")

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]
