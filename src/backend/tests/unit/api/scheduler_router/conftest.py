"""Fixtures for the scheduler router tests: the app, its client and request samples."""

from datetime import datetime
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from src.dependencies.admin_auth import (
    get_admin_user,
    get_authenticated_user,
    require_authenticated_user,
)
from src.schemas.schedule import (
    ScheduleCreate,
    ScheduleCreateFromExecution,
    ScheduleUpdate,
)
from src.schemas.scheduler import SchedulerJobCreate, SchedulerJobUpdate
from src.utils.user_context import GroupContext


@pytest.fixture
def mock_scheduler_service():
    """Create a mock scheduler service."""
    service = AsyncMock()
    return service


@pytest.fixture
def mock_group_context():
    """Create a mock group context."""
    context = GroupContext(
        group_ids=["group-123"], group_email="test@example.com", user_id="user-123"
    )
    return context


@pytest.fixture
def app(mock_scheduler_service, mock_group_context):
    """Create a FastAPI app with mocked dependencies."""
    from fastapi import FastAPI

    from src.api.scheduler_router import get_scheduler_service, router
    from src.dependencies.providers import get_group_context
    from tests.unit.api.conftest import register_exception_handlers

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)

    # Create override functions
    async def override_get_scheduler_service():
        return mock_scheduler_service

    async def override_get_group_context():
        return mock_group_context

    # Override dependencies
    app.dependency_overrides[get_scheduler_service] = override_get_scheduler_service
    app.dependency_overrides[get_group_context] = override_get_group_context

    return app


@pytest.fixture
def mock_current_user():
    """Create a mock authenticated user."""

    from src.models.enums import UserRole, UserStatus

    class MockUser:
        def __init__(self):
            self.id = "current-user-123"
            self.username = "testuser"
            self.email = "test@example.com"
            self.role = UserRole.REGULAR
            self.status = UserStatus.ACTIVE
            self.created_at = datetime.utcnow()
            self.updated_at = datetime.utcnow()

    return MockUser()


@pytest.fixture
def client(app, mock_current_user):
    """Create a test client."""
    # Override authentication dependencies for testing
    app.dependency_overrides[require_authenticated_user] = lambda: mock_current_user
    app.dependency_overrides[get_authenticated_user] = lambda: mock_current_user
    app.dependency_overrides[get_admin_user] = lambda: mock_current_user

    return TestClient(app)


@pytest.fixture
def sample_schedule_create():
    """Create a sample schedule creation request."""
    return ScheduleCreate(
        name="Test Schedule",
        cron_expression="0 9 * * *",
        agents_yaml={"agent1": {"role": "tester"}},
        tasks_yaml={"task1": {"description": "test task"}},
        inputs={"input1": "value1"},
        is_active=True,
        model="gpt-4o-mini",
    )


@pytest.fixture
def sample_schedule_from_execution():
    """Create a sample schedule from execution request."""
    return ScheduleCreateFromExecution(
        name="Schedule from Execution",
        cron_expression="0 10 * * *",
        execution_id=123,
        is_active=True,
    )


@pytest.fixture
def sample_schedule_update():
    """Create a sample schedule update request."""
    return ScheduleUpdate(
        name="Updated Schedule",
        cron_expression="0 11 * * *",
        agents_yaml={"agent2": {"role": "updated_tester"}},
        tasks_yaml={"task2": {"description": "updated test task"}},
        inputs={"input2": "value2"},
        is_active=False,
        model="gpt-4",
    )


@pytest.fixture
def sample_job_create():
    """Create a sample scheduler job creation request."""
    return SchedulerJobCreate(
        name="Test Job",
        description="Test scheduler job",
        schedule="0 9 * * *",
        enabled=True,
        job_data={"config": "test"},
    )


@pytest.fixture
def sample_job_update():
    """Create a sample scheduler job update request."""
    return SchedulerJobUpdate(
        name="Updated Job",
        description="Updated test job",
        schedule="0 10 * * *",
        enabled=False,
        job_data={"config": "updated"},
    )
