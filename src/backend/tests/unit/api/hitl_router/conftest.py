"""Fixtures for the HITL router tests: the webhook service and response samples."""

from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from src.schemas.hitl import (
    HITLApprovalListResponse,
    HITLApprovalResponse,
    HITLWebhookEventEnum,
    HITLWebhookListResponse,
    HITLWebhookResponse,
)
from src.services.hitl.webhook import HITLWebhookService


@pytest.fixture
def mock_webhook_service() -> AsyncMock:
    """Create a mock webhook service."""
    return AsyncMock(spec=HITLWebhookService)


@pytest.fixture
def sample_approval_list_response(
    sample_approval_response: HITLApprovalResponse,
) -> HITLApprovalListResponse:
    """Create a sample approval list response."""
    return HITLApprovalListResponse(
        items=[sample_approval_response],
        total=1,
        limit=50,
        offset=0,
    )


@pytest.fixture
def sample_webhook_response() -> HITLWebhookResponse:
    """Create a sample webhook response."""
    now = datetime.now(timezone.utc)
    return HITLWebhookResponse(
        id=1,
        group_id="test-group-123",
        name="Test Webhook",
        url="https://example.com/webhook",
        enabled=True,
        events=[HITLWebhookEventEnum.GATE_REACHED],
        headers={"X-Custom-Header": "value"},
        created_at=now,
        updated_at=None,
    )


@pytest.fixture
def sample_webhook_list_response(
    sample_webhook_response: HITLWebhookResponse,
) -> HITLWebhookListResponse:
    """Create a sample webhook list response."""
    return HITLWebhookListResponse(
        items=[sample_webhook_response],
        total=1,
    )
