"""Repositories, service and approval fixtures shared by the HITLService suites."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from src.models.hitl_approval import HITLApprovalStatus
from src.services.hitl.service import HITLService

from .support import MockHITLApproval


@pytest.fixture
def mock_session():
    """Create a mock async database session."""
    session = AsyncMock()
    session.flush = AsyncMock()
    session.refresh = AsyncMock()
    return session


@pytest.fixture
def mock_approval_repository():
    """Create a mock HITL approval repository."""
    return AsyncMock()


@pytest.fixture
def mock_webhook_repository():
    """Create a mock HITL webhook repository."""
    return AsyncMock()


@pytest.fixture
def hitl_service(mock_session, mock_approval_repository, mock_webhook_repository):
    """Create an HITLService instance with mocked dependencies."""
    service = HITLService(
        session=mock_session,
        approval_repository=mock_approval_repository,
        webhook_repository=mock_webhook_repository,
    )
    return service


@pytest.fixture
def mock_approval():
    """Create a mock HITL approval."""
    return MockHITLApproval()


@pytest.fixture
def mock_approval_with_allowed_approvers():
    """Create a mock approval with specific allowed approvers."""
    return MockHITLApproval(
        allowed_approvers=["admin@example.com", "manager@example.com"]
    )


@pytest.fixture
def mock_expired_approval():
    """Create a mock expired approval."""
    return MockHITLApproval(
        is_expired=True, expires_at=datetime.now(timezone.utc) - timedelta(hours=1)
    )


@pytest.fixture
def mock_processed_approval():
    """Create a mock already processed approval."""
    return MockHITLApproval(
        status=HITLApprovalStatus.APPROVED,
        responded_by="approver@example.com",
        responded_at=datetime.now(timezone.utc),
    )


@pytest.fixture
def gate_config():
    """Create a sample gate configuration."""
    return {
        "message": "Please review the output before proceeding",
        "timeout_seconds": 3600,
        "timeout_action": "auto_reject",
        "require_comment": False,
        "allowed_approvers": None,
    }
