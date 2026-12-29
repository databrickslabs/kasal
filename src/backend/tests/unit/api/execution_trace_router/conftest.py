"""Fixtures for the execution trace router tests: the app and its client."""

from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from src.dependencies.admin_auth import (
    get_admin_user,
    get_authenticated_user,
    require_authenticated_user,
)
from src.utils.user_context import GroupContext


@pytest.fixture
def mock_group_context():
    """Create a mock group context."""
    # Admin of one workspace: DELETE /traces/ checks the role
    # (see test_execution_trace_router_roles.py).
    return GroupContext(
        group_ids=["group-123"],
        group_email="test@example.com",
        user_id="user-123",
        user_role="admin",
    )


@pytest.fixture
def app(mock_group_context):
    """Create a FastAPI app with mocked dependencies."""
    from fastapi import FastAPI

    from src.api.execution_trace_router import router
    from src.dependencies.providers import get_group_context
    from tests.unit.api.conftest import register_exception_handlers

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)

    async def override_get_group_context():
        return mock_group_context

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
