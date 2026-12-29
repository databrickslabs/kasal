"""HITL webhook schemas: create, update, responses and the delivered payload."""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.schemas.hitl import (
    HITLApprovalStatusEnum,
    HITLWebhookBase,
    HITLWebhookCreate,
    HITLWebhookEventEnum,
    HITLWebhookListResponse,
    HITLWebhookPayload,
    HITLWebhookResponse,
    HITLWebhookUpdate,
)


class TestHITLWebhookBase:
    """Test cases for HITLWebhookBase schema."""

    def test_valid_webhook_base(self):
        """Test valid webhook base with required fields."""
        webhook = HITLWebhookBase(name="My Webhook", url="https://example.com/webhook")
        assert webhook.name == "My Webhook"
        assert webhook.url == "https://example.com/webhook"
        assert webhook.enabled is True  # Default
        assert webhook.events == [HITLWebhookEventEnum.GATE_REACHED]  # Default
        assert webhook.headers is None
        assert webhook.flow_id is None  # Default - applies to all flows

    def test_webhook_with_all_fields(self):
        """Test webhook with all fields specified."""
        webhook = HITLWebhookBase(
            name="Production Webhook",
            url="https://example.com/webhook/hitl",
            flow_id="flow_policies_123",
            enabled=False,
            events=[
                HITLWebhookEventEnum.GATE_REACHED,
                HITLWebhookEventEnum.GATE_APPROVED,
                HITLWebhookEventEnum.GATE_REJECTED,
            ],
            headers={"Authorization": "Bearer token123"},
        )
        assert webhook.name == "Production Webhook"
        assert webhook.flow_id == "flow_policies_123"
        assert webhook.enabled is False
        assert len(webhook.events) == 3
        assert webhook.headers == {"Authorization": "Bearer token123"}

    def test_flow_id_max_length(self):
        """Test that flow_id respects max length of 100."""
        long_flow_id = "x" * 101
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookBase(
                name="Test", url="https://example.com/webhook", flow_id=long_flow_id
            )
        assert "flow_id" in str(exc_info.value).lower()

    def test_name_min_length(self):
        """Test that name has minimum length of 1."""
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookBase(name="", url="https://example.com/webhook")
        assert "name" in str(exc_info.value).lower()

    def test_name_max_length(self):
        """Test that name respects max length of 255."""
        long_name = "x" * 256
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookBase(name=long_name, url="https://example.com/webhook")
        assert "name" in str(exc_info.value).lower()

    def test_url_min_length(self):
        """Test that url has minimum length of 1."""
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookBase(name="Test", url="")
        assert "url" in str(exc_info.value).lower()

    def test_url_max_length(self):
        """Test that url respects max length of 1000."""
        long_url = "https://example.com/" + "x" * 1000
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookBase(name="Test", url=long_url)
        assert "url" in str(exc_info.value).lower()


class TestHITLWebhookCreate:
    """Test cases for HITLWebhookCreate schema."""

    def test_create_without_secret(self):
        """Test webhook creation without secret."""
        webhook = HITLWebhookCreate(
            name="My Webhook", url="https://example.com/webhook"
        )
        assert webhook.secret is None

    def test_create_with_secret(self):
        """Test webhook creation with secret."""
        webhook = HITLWebhookCreate(
            name="Secure Webhook",
            url="https://example.com/webhook",
            secret="my-secret-key",
        )
        assert webhook.secret == "my-secret-key"

    def test_create_with_flow_id(self):
        """Test webhook creation with flow_id for flow-specific webhook."""
        webhook = HITLWebhookCreate(
            name="Flow-Specific Webhook",
            url="https://example.com/webhook",
            flow_id="flow_policies_123",
        )
        assert webhook.flow_id == "flow_policies_123"
        assert webhook.name == "Flow-Specific Webhook"

    def test_secret_max_length(self):
        """Test that secret respects max length of 255."""
        long_secret = "x" * 256
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookCreate(
                name="Test", url="https://example.com/webhook", secret=long_secret
            )
        assert "secret" in str(exc_info.value).lower()

    def test_extra_fields_forbidden(self):
        """Test that extra fields are forbidden."""
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookCreate(
                name="Test", url="https://example.com/webhook", extra_field="value"
            )
        assert "extra" in str(exc_info.value).lower()

    def test_inherits_from_base(self):
        """Test that HITLWebhookCreate inherits from HITLWebhookBase."""
        assert issubclass(HITLWebhookCreate, HITLWebhookBase)


class TestHITLWebhookUpdate:
    """Test cases for HITLWebhookUpdate schema."""

    def test_all_fields_optional(self):
        """Test that all fields are optional for update."""
        update = HITLWebhookUpdate()
        assert update.name is None
        assert update.url is None
        assert update.flow_id is None
        assert update.enabled is None
        assert update.events is None
        assert update.headers is None
        assert update.secret is None

    def test_partial_update(self):
        """Test partial update with only some fields."""
        update = HITLWebhookUpdate(name="Updated Name", enabled=False)
        assert update.name == "Updated Name"
        assert update.enabled is False
        assert update.url is None

    def test_full_update(self):
        """Test update with all fields."""
        update = HITLWebhookUpdate(
            name="New Name",
            url="https://example.com/new-webhook",
            flow_id="flow_new_123",
            enabled=True,
            events=[HITLWebhookEventEnum.GATE_APPROVED],
            headers={"X-Custom": "Header"},
            secret="new-secret",
        )
        assert update.name == "New Name"
        assert update.url == "https://example.com/new-webhook"
        assert update.flow_id == "flow_new_123"
        assert update.enabled is True
        assert update.events == [HITLWebhookEventEnum.GATE_APPROVED]
        assert update.headers == {"X-Custom": "Header"}
        assert update.secret == "new-secret"

    def test_update_flow_id_only(self):
        """Test updating only flow_id to change webhook scope."""
        update = HITLWebhookUpdate(flow_id="flow_specific_456")
        assert update.flow_id == "flow_specific_456"
        assert update.name is None
        assert update.url is None

    def test_extra_fields_forbidden(self):
        """Test that extra fields are forbidden."""
        with pytest.raises(ValidationError) as exc_info:
            HITLWebhookUpdate(extra_field="value")
        assert "extra" in str(exc_info.value).lower()


class TestHITLWebhookResponse:
    """Test cases for HITLWebhookResponse schema."""

    def test_valid_response(self):
        """Test valid webhook response."""
        now = datetime.now(timezone.utc)
        response = HITLWebhookResponse(
            id=1,
            group_id="group_abc",
            name="My Webhook",
            url="https://example.com/webhook",
            enabled=True,
            events=[HITLWebhookEventEnum.GATE_REACHED],
            headers=None,
            created_at=now,
            updated_at=None,
        )
        assert response.id == 1
        assert response.group_id == "group_abc"
        assert response.name == "My Webhook"
        assert response.flow_id is None  # Global webhook by default
        assert response.created_at == now
        assert response.updated_at is None

    def test_response_with_flow_id(self):
        """Test webhook response with flow_id for flow-specific webhook."""
        now = datetime.now(timezone.utc)
        response = HITLWebhookResponse(
            id=2,
            group_id="group_abc",
            flow_id="flow_policies_123",
            name="Flow Webhook",
            url="https://example.com/webhook",
            enabled=True,
            events=[HITLWebhookEventEnum.GATE_REACHED],
            headers=None,
            created_at=now,
            updated_at=None,
        )
        assert response.id == 2
        assert response.flow_id == "flow_policies_123"
        assert response.name == "Flow Webhook"

    def test_from_attributes_config(self):
        """Test that from_attributes is enabled for ORM conversion."""
        assert HITLWebhookResponse.model_config.get("from_attributes") is True

    def test_inherits_from_base(self):
        """Test that HITLWebhookResponse inherits from HITLWebhookBase."""
        assert issubclass(HITLWebhookResponse, HITLWebhookBase)


class TestHITLWebhookListResponse:
    """Test cases for HITLWebhookListResponse schema."""

    def test_valid_list_response(self):
        """Test valid webhook list response."""
        now = datetime.now(timezone.utc)
        item = {
            "id": 1,
            "group_id": "group_abc",
            "flow_id": None,  # Global webhook
            "name": "Test Webhook",
            "url": "https://example.com/webhook",
            "enabled": True,
            "events": [HITLWebhookEventEnum.GATE_REACHED],
            "headers": None,
            "created_at": now,
            "updated_at": None,
        }
        response = HITLWebhookListResponse(items=[item], total=1)
        assert len(response.items) == 1
        assert response.items[0].flow_id is None

    def test_list_response_with_flow_specific_webhooks(self):
        """Test list response with flow-specific webhooks."""
        now = datetime.now(timezone.utc)
        items = [
            {
                "id": 1,
                "group_id": "group_abc",
                "flow_id": None,  # Global webhook
                "name": "Global Webhook",
                "url": "https://example.com/global-webhook",
                "enabled": True,
                "events": [HITLWebhookEventEnum.GATE_REACHED],
                "headers": None,
                "created_at": now,
                "updated_at": None,
            },
            {
                "id": 2,
                "group_id": "group_abc",
                "flow_id": "flow_policies_123",  # Flow-specific webhook
                "name": "Policies Webhook",
                "url": "https://example.com/policies-webhook",
                "enabled": True,
                "events": [HITLWebhookEventEnum.GATE_REACHED],
                "headers": None,
                "created_at": now,
                "updated_at": None,
            },
        ]
        response = HITLWebhookListResponse(items=items, total=2)
        assert len(response.items) == 2
        assert response.items[0].flow_id is None
        assert response.items[1].flow_id == "flow_policies_123"
        assert response.total == 2

    def test_empty_list_response(self):
        """Test empty webhook list response."""
        response = HITLWebhookListResponse(items=[], total=0)
        assert len(response.items) == 0
        assert response.total == 0


class TestHITLWebhookPayload:
    """Test cases for HITLWebhookPayload schema."""

    def test_valid_gate_reached_payload(self):
        """Test valid webhook payload for gate reached event."""
        now = datetime.now(timezone.utc)
        payload = HITLWebhookPayload(
            event=HITLWebhookEventEnum.GATE_REACHED,
            timestamp=now,
            approval_id=1,
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            message="Approval required",
        )
        assert payload.event == HITLWebhookEventEnum.GATE_REACHED
        assert payload.approval_id == 1
        assert payload.message == "Approval required"

    def test_valid_completed_event_payload(self):
        """Test valid webhook payload for completed event."""
        now = datetime.now(timezone.utc)
        payload = HITLWebhookPayload(
            event=HITLWebhookEventEnum.GATE_APPROVED,
            timestamp=now,
            approval_id=1,
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            message="Approval required",
            previous_crew_name="Research Crew",
            previous_crew_output_preview="Research output preview...",
            status=HITLApprovalStatusEnum.APPROVED,
            responded_by="user@example.com",
            approval_url="https://app.example.com/approvals/1",
            expires_at=now,
        )
        assert payload.event == HITLWebhookEventEnum.GATE_APPROVED
        assert payload.status == HITLApprovalStatusEnum.APPROVED
        assert payload.responded_by == "user@example.com"

    def test_optional_fields_defaults(self):
        """Test that optional fields have correct defaults."""
        now = datetime.now(timezone.utc)
        payload = HITLWebhookPayload(
            event=HITLWebhookEventEnum.GATE_REACHED,
            timestamp=now,
            approval_id=1,
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            message="Test",
        )
        assert payload.previous_crew_name is None
        assert payload.previous_crew_output_preview is None
        assert payload.status is None
        assert payload.responded_by is None
        assert payload.approval_url is None
        assert payload.expires_at is None
