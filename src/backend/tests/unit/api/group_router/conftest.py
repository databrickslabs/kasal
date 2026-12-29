"""Fixtures for the group router tests: the app, its client and the session."""

from datetime import datetime
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.group_router import router
from src.dependencies.admin_auth import (
    get_admin_user,
    get_authenticated_user,
    get_system_admin_user,
    require_authenticated_user,
)
from src.models.enums import UserRole, UserStatus


@pytest.fixture
def mock_db_session():
    """Create a mock database session."""
    return AsyncMock(spec=AsyncSession)


@pytest.fixture
def mock_current_user():
    """Create a mock authenticated user."""

    class MockUser:
        def __init__(self):
            self.id = "current-user-123"
            self.username = "testuser"
            self.email = "admin@example.com"
            self.role = UserRole.ADMIN
            self.status = UserStatus.ACTIVE
            self.created_at = datetime.utcnow()
            self.updated_at = datetime.utcnow()
            self.is_system_admin = True  # System admin for tests

    return MockUser()


@pytest.fixture
def mock_group_context():
    """Create a mock group context."""

    class MockGroupContext:
        def __init__(self):
            self.primary_group_id = "group-1"
            self.group_email = "test@example.com"
            self.user_id = "user-123"
            self.access_token = "test-token"
            self.user_role = "admin"  # Add user_role attribute

    return MockGroupContext()


@pytest.fixture
def app(mock_db_session, mock_current_user, mock_group_context):
    """Create a FastAPI app with mocked dependencies."""
    from tests.unit.api.conftest import register_exception_handlers

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)

    def override_auth():
        return mock_current_user

    async def override_group_context(
        request=None,
        x_forwarded_email=None,
        x_forwarded_access_token=None,
        x_auth_request_email=None,
        x_auth_request_user=None,
        x_auth_request_access_token=None,
    ):
        return mock_group_context

    from src.dependencies.providers import get_group_context

    app.dependency_overrides[require_authenticated_user] = override_auth
    app.dependency_overrides[get_authenticated_user] = override_auth
    app.dependency_overrides[get_admin_user] = override_auth
    app.dependency_overrides[get_system_admin_user] = override_auth
    app.dependency_overrides[get_group_context] = override_group_context

    return app


@pytest.fixture
def client(app):
    """Create a test client."""
    return TestClient(app)
