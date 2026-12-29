"""Scheduler router: scheduler job list, create and update endpoints."""

from unittest.mock import AsyncMock

import pytest

from .support import MockSchedulerJobResponse


class TestGetAllJobs:
    """Test cases for get all jobs endpoint."""

    def test_get_all_jobs_endpoint_is_reachable(self, client, mock_scheduler_service):
        """/jobs is declared before /{schedule_id}, so it is not parsed as an id.

        It used to be declared after it and answered 422 (int_parsing on
        schedule_id="jobs").
        """
        mock_scheduler_service.get_all_jobs_for_group.return_value = []

        response = client.get("/schedules/jobs")

        assert response.status_code == 200
        assert response.json() == []
        mock_scheduler_service.get_all_jobs_for_group.assert_awaited_once()

    def test_get_all_jobs_function_direct(self, mock_group_context):
        """Test get_all_jobs function directly for success path."""
        import asyncio

        from src.api.scheduler_router import get_all_jobs

        mock_service = AsyncMock()
        jobs = [MockSchedulerJobResponse(id=1), MockSchedulerJobResponse(id=2)]
        mock_service.get_all_jobs_for_group.return_value = jobs

        async def test_success():
            result = await get_all_jobs(mock_service, group_context=mock_group_context)
            assert len(result) == 2
            assert result[0].id == 1
            assert result[1].id == 2
            mock_service.get_all_jobs_for_group.assert_called_once()

        asyncio.run(test_success())

    def test_get_all_jobs_exception_handling_lines_218_222(self, mock_group_context):
        """Test the exception handling in get_all_jobs endpoint.

        The function now lets exceptions propagate to global handlers.
        """
        import asyncio

        from src.api.scheduler_router import get_all_jobs

        # Create a mock service that raises an exception
        mock_service = AsyncMock()
        mock_service.get_all_jobs_for_group.side_effect = Exception("Database error")

        # Test the function directly - exception propagates
        async def test_exception_path():
            with pytest.raises(Exception, match="Database error"):
                await get_all_jobs(mock_service, group_context=mock_group_context)
            mock_service.get_all_jobs_for_group.assert_called_once()

        asyncio.run(test_exception_path())


class TestCreateJob:
    """Test cases for create job endpoint."""

    def test_create_job_endpoint_success(
        self, client, mock_scheduler_service, sample_job_create
    ):
        """Test successful job creation via endpoint.

        The POST /schedules/jobs route works correctly since it doesn't conflict
        with /{schedule_id} route (different HTTP method).
        """
        created_job = MockSchedulerJobResponse()
        mock_scheduler_service.create_job_with_group.return_value = created_job

        response = client.post("/schedules/jobs", json=sample_job_create.model_dump())

        assert response.status_code == 200
        data = response.json()
        assert data["id"] == 1
        assert data["name"] == "Test Job"
        mock_scheduler_service.create_job_with_group.assert_called_once()

    def test_create_job_endpoint_exception(
        self, client, mock_scheduler_service, sample_job_create
    ):
        """Test job creation endpoint with exception."""
        mock_scheduler_service.create_job_with_group.side_effect = Exception(
            "Database error"
        )

        response = client.post("/schedules/jobs", json=sample_job_create.model_dump())

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    def test_create_job_function_direct(self, sample_job_create, mock_group_context):
        """Test job creation function directly to achieve coverage."""
        import asyncio

        from src.api.scheduler_router import create_job

        mock_service = AsyncMock()
        created_job = MockSchedulerJobResponse()
        mock_service.create_job_with_group.return_value = created_job

        async def test_success():
            result = await create_job(
                sample_job_create, mock_service, group_context=mock_group_context
            )
            assert result.id == 1
            mock_service.create_job_with_group.assert_called_once()

        asyncio.run(test_success())

    def test_create_job_function_exception(self, sample_job_create, mock_group_context):
        """Test job creation function exception handling."""
        import asyncio

        from src.api.scheduler_router import create_job

        mock_service = AsyncMock()
        mock_service.create_job_with_group.side_effect = Exception("Database error")

        async def test_exception():
            with pytest.raises(Exception, match="Database error"):
                await create_job(
                    sample_job_create, mock_service, group_context=mock_group_context
                )

        asyncio.run(test_exception())


class TestUpdateJob:
    """Test cases for update job endpoint."""

    def test_update_job_endpoint_success(
        self, client, mock_scheduler_service, sample_job_update
    ):
        """Test successful job update via endpoint.

        The PUT /schedules/jobs/{job_id} route actually works correctly.
        """
        # Set up the mock to return a proper job object, not an AsyncMock
        updated_job = MockSchedulerJobResponse(name="Updated Job")
        mock_scheduler_service.update_job_with_group_check.return_value = updated_job

        response = client.put("/schedules/jobs/1", json=sample_job_update.model_dump())

        assert response.status_code == 200
        data = response.json()
        assert data["name"] == "Updated Job"
        mock_scheduler_service.update_job_with_group_check.assert_called_once()

    def test_update_job_endpoint_exception(
        self, client, mock_scheduler_service, sample_job_update
    ):
        """Test job update endpoint with exception."""
        mock_scheduler_service.update_job_with_group_check.side_effect = Exception(
            "Database error"
        )

        response = client.put("/schedules/jobs/1", json=sample_job_update.model_dump())

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    def test_update_job_function_direct(self, sample_job_update, mock_group_context):
        """Test job update function directly to achieve coverage."""
        import asyncio

        from src.api.scheduler_router import update_job

        mock_service = AsyncMock()
        updated_job = MockSchedulerJobResponse(name="Updated Job")
        mock_service.update_job_with_group_check.return_value = updated_job

        async def test_success():
            result = await update_job(
                1, sample_job_update, mock_service, group_context=mock_group_context
            )
            assert result.name == "Updated Job"
            mock_service.update_job_with_group_check.assert_called_once()

        asyncio.run(test_success())

    def test_update_job_function_exception(self, sample_job_update, mock_group_context):
        """Test job update function exception handling."""
        import asyncio

        from src.api.scheduler_router import update_job

        mock_service = AsyncMock()
        mock_service.update_job_with_group_check.side_effect = Exception(
            "Database error"
        )

        async def test_exception():
            with pytest.raises(Exception, match="Database error"):
                await update_job(
                    1, sample_job_update, mock_service, group_context=mock_group_context
                )

        asyncio.run(test_exception())
