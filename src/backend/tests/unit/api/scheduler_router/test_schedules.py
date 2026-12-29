"""Scheduler router: schedule create, list, get, update, delete and toggle endpoints."""

from fastapi import HTTPException

from .support import MockScheduleListResponse, MockScheduleResponse


class TestCreateSchedule:
    """Test cases for create schedule endpoint."""

    def test_create_schedule_success(
        self, client, mock_scheduler_service, mock_group_context, sample_schedule_create
    ):
        """Test successful schedule creation."""
        created_schedule = MockScheduleResponse()
        mock_scheduler_service.create_schedule.return_value = created_schedule

        response = client.post("/schedules", json=sample_schedule_create.model_dump())

        assert response.status_code == 201
        data = response.json()
        assert data["id"] == 1
        assert data["name"] == "Test Schedule"
        mock_scheduler_service.create_schedule.assert_called_once_with(
            sample_schedule_create, mock_group_context
        )

    def test_create_schedule_http_exception(
        self, client, mock_scheduler_service, mock_group_context, sample_schedule_create
    ):
        """Test schedule creation with HTTP exception."""
        mock_scheduler_service.create_schedule.side_effect = HTTPException(
            status_code=400, detail="Invalid cron expression"
        )

        response = client.post("/schedules", json=sample_schedule_create.model_dump())

        assert response.status_code == 400
        assert "Invalid cron expression" in response.json()["detail"]


class TestCreateScheduleFromExecution:
    """Test cases for create schedule from execution endpoint."""

    def test_create_schedule_from_execution_success(
        self,
        client,
        mock_scheduler_service,
        mock_group_context,
        sample_schedule_from_execution,
    ):
        """Test successful schedule creation from execution."""
        created_schedule = MockScheduleResponse(name="Schedule from Execution")
        mock_scheduler_service.create_schedule_from_execution.return_value = (
            created_schedule
        )

        response = client.post(
            "/schedules/from-execution",
            json=sample_schedule_from_execution.model_dump(),
        )

        assert response.status_code == 201
        data = response.json()
        assert data["name"] == "Schedule from Execution"
        mock_scheduler_service.create_schedule_from_execution.assert_called_once_with(
            sample_schedule_from_execution, mock_group_context
        )

    def test_create_schedule_from_execution_http_exception(
        self,
        client,
        mock_scheduler_service,
        mock_group_context,
        sample_schedule_from_execution,
    ):
        """Test schedule creation from execution with HTTP exception."""
        mock_scheduler_service.create_schedule_from_execution.side_effect = (
            HTTPException(status_code=404, detail="Execution not found")
        )

        response = client.post(
            "/schedules/from-execution",
            json=sample_schedule_from_execution.model_dump(),
        )

        assert response.status_code == 404
        assert "Execution not found" in response.json()["detail"]


class TestListSchedules:
    """Test cases for list schedules endpoint."""

    def test_list_schedules_success(
        self, client, mock_scheduler_service, mock_group_context
    ):
        """Test successful schedules listing."""
        schedules = [MockScheduleResponse(id=1), MockScheduleResponse(id=2)]
        schedule_list = MockScheduleListResponse(schedules=schedules, count=2)
        mock_scheduler_service.get_all_schedules.return_value = schedule_list

        response = client.get("/schedules")

        assert response.status_code == 200
        data = response.json()
        assert len(data) == 2
        assert data[0]["id"] == 1
        assert data[1]["id"] == 2


class TestGetSchedule:
    """Test cases for get schedule endpoint."""

    def test_get_schedule_success(self, client, mock_scheduler_service):
        """Test successful schedule retrieval."""
        schedule = MockScheduleResponse()
        mock_scheduler_service.get_schedule_by_id_with_group_check.return_value = (
            schedule
        )

        response = client.get("/schedules/1")

        assert response.status_code == 200
        data = response.json()
        assert data["id"] == 1
        assert data["name"] == "Test Schedule"
        mock_scheduler_service.get_schedule_by_id_with_group_check.assert_called_once()

    def test_get_schedule_http_exception(self, client, mock_scheduler_service):
        """Test getting schedule with HTTP exception."""
        mock_scheduler_service.get_schedule_by_id_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.get("/schedules/999")

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]


class TestUpdateSchedule:
    """Test cases for update schedule endpoint."""

    def test_update_schedule_success(
        self, client, mock_scheduler_service, sample_schedule_update
    ):
        """Test successful schedule update."""
        updated_schedule = MockScheduleResponse(name="Updated Schedule")
        mock_scheduler_service.update_schedule_with_group_check.return_value = (
            updated_schedule
        )

        response = client.put("/schedules/1", json=sample_schedule_update.model_dump())

        assert response.status_code == 200
        data = response.json()
        assert data["name"] == "Updated Schedule"
        mock_scheduler_service.update_schedule_with_group_check.assert_called_once()

    def test_update_schedule_http_exception(
        self, client, mock_scheduler_service, sample_schedule_update
    ):
        """Test updating schedule with HTTP exception."""
        mock_scheduler_service.update_schedule_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.put(
            "/schedules/999", json=sample_schedule_update.model_dump()
        )

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]


class TestDeleteSchedule:
    """Test cases for delete schedule endpoint."""

    def test_delete_schedule_success(self, client, mock_scheduler_service):
        """Test successful schedule deletion."""
        mock_scheduler_service.delete_schedule_with_group_check.return_value = {
            "message": "Schedule deleted successfully"
        }

        response = client.delete("/schedules/1")

        assert response.status_code == 200
        data = response.json()
        assert "deleted successfully" in data["message"]
        mock_scheduler_service.delete_schedule_with_group_check.assert_called_once()

    def test_delete_schedule_http_exception(self, client, mock_scheduler_service):
        """Test deleting schedule with HTTP exception."""
        mock_scheduler_service.delete_schedule_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.delete("/schedules/999")

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]


class TestToggleSchedule:
    """Test cases for toggle schedule endpoint."""

    def test_toggle_schedule_success(self, client, mock_scheduler_service):
        """Test successful schedule toggle."""
        toggled_schedule = MockScheduleResponse(is_active=False)
        mock_scheduler_service.toggle_schedule_with_group_check.return_value = (
            toggled_schedule
        )

        response = client.post("/schedules/1/toggle")

        assert response.status_code == 200
        data = response.json()
        assert data["is_active"] is False
        mock_scheduler_service.toggle_schedule_with_group_check.assert_called_once()

    def test_toggle_schedule_http_exception(self, client, mock_scheduler_service):
        """Test toggling schedule with HTTP exception."""
        mock_scheduler_service.toggle_schedule_with_group_check.side_effect = (
            HTTPException(status_code=404, detail="Schedule not found")
        )

        response = client.post("/schedules/999/toggle")

        assert response.status_code == 404
        assert "Schedule not found" in response.json()["detail"]


class TestGetSchedulerServiceDependency:
    """Test cases for get_scheduler_service dependency function - line 31."""

    def test_get_scheduler_service_dependency(self):
        """Test the get_scheduler_service dependency function directly."""
        from unittest.mock import Mock

        from src.api.scheduler_router import get_scheduler_service

        # Create a mock database session
        mock_db = Mock()

        # Test the dependency function directly
        import asyncio

        async def test_dependency():
            service = await get_scheduler_service(mock_db)
            assert service is not None
            # The service should be a SchedulerService instance
            from src.services.scheduling.scheduler import SchedulerService

            assert isinstance(service, SchedulerService)
            assert service.session == mock_db

        # Run the async test
        asyncio.run(test_dependency())
