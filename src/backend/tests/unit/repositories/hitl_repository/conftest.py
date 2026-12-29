"""Session, repository and sample-row fixtures for the HITL repository tests."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.hitl_repository import (
    HITLApprovalRepository,
    HITLWebhookRepository,
)

from .support import MockHITLApproval, MockHITLWebhook


@pytest.fixture
def mock_async_session():
    """Create a mock async database session."""
    return AsyncMock(spec=AsyncSession)


@pytest.fixture
def hitl_approval_repository(mock_async_session):
    """Create an HITL approval repository with async session."""
    return HITLApprovalRepository(session=mock_async_session)


@pytest.fixture
def hitl_webhook_repository(mock_async_session):
    """Create an HITL webhook repository with async session."""
    return HITLWebhookRepository(session=mock_async_session)


@pytest.fixture
def sample_approval():
    """Create a sample HITL approval for testing."""
    return MockHITLApproval()


@pytest.fixture
def sample_approvals():
    """Create multiple sample HITL approvals for testing."""
    return [
        MockHITLApproval(id=1, execution_id="exec-1", crew_sequence=1),
        MockHITLApproval(id=2, execution_id="exec-1", crew_sequence=2),
        MockHITLApproval(id=3, execution_id="exec-2", crew_sequence=1),
    ]


@pytest.fixture
def sample_webhook():
    """Create a sample HITL webhook for testing."""
    return MockHITLWebhook()


@pytest.fixture
def sample_webhooks():
    """Create multiple sample HITL webhooks for testing."""
    return [
        MockHITLWebhook(
            id=1, name="Webhook 1", events=["gate_reached", "gate_approved"]
        ),
        MockHITLWebhook(id=2, name="Webhook 2", events=["gate_rejected"]),
        MockHITLWebhook(id=3, name="Webhook 3", enabled=False, events=["gate_reached"]),
    ]
