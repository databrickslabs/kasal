"""HITL enum values, and the schemas that must accept every one of them."""

from datetime import datetime, timezone

import pytest

from src.schemas.hitl import (
    HITLActionResponse,
    HITLApprovalResponse,
    HITLApprovalStatusEnum,
    HITLRejectionActionEnum,
    HITLRejectRequest,
    HITLTimeoutActionEnum,
    HITLWebhookBase,
    HITLWebhookEventEnum,
)


class TestHITLApprovalStatusEnum:
    """Test cases for HITLApprovalStatusEnum."""

    def test_all_status_values(self):
        """Test all HITL approval status enum values exist."""
        assert HITLApprovalStatusEnum.PENDING == "pending"
        assert HITLApprovalStatusEnum.APPROVED == "approved"
        assert HITLApprovalStatusEnum.REJECTED == "rejected"
        assert HITLApprovalStatusEnum.TIMEOUT == "timeout"
        assert HITLApprovalStatusEnum.RETRY == "retry"

    def test_status_enum_count(self):
        """Test that enum has exactly 5 values."""
        assert len(HITLApprovalStatusEnum) == 5

    def test_status_is_str_enum(self):
        """Test that status enum is a string enum."""
        assert isinstance(HITLApprovalStatusEnum.PENDING, str)
        assert HITLApprovalStatusEnum.PENDING.value == "pending"

    def test_status_enum_member_access(self):
        """Test enum member access by value."""
        assert HITLApprovalStatusEnum("pending") == HITLApprovalStatusEnum.PENDING
        assert HITLApprovalStatusEnum("approved") == HITLApprovalStatusEnum.APPROVED

    def test_status_enum_invalid_value(self):
        """Test that invalid status value raises ValueError."""
        with pytest.raises(ValueError):
            HITLApprovalStatusEnum("invalid_status")


class TestHITLTimeoutActionEnum:
    """Test cases for HITLTimeoutActionEnum."""

    def test_all_timeout_action_values(self):
        """Test all timeout action enum values exist."""
        assert HITLTimeoutActionEnum.AUTO_REJECT == "auto_reject"
        assert HITLTimeoutActionEnum.FAIL == "fail"

    def test_timeout_action_enum_count(self):
        """Test that enum has exactly 2 values."""
        assert len(HITLTimeoutActionEnum) == 2

    def test_timeout_action_is_str_enum(self):
        """Test that timeout action enum is a string enum."""
        assert isinstance(HITLTimeoutActionEnum.AUTO_REJECT, str)
        assert HITLTimeoutActionEnum.AUTO_REJECT.value == "auto_reject"


class TestHITLRejectionActionEnum:
    """Test cases for HITLRejectionActionEnum."""

    def test_all_rejection_action_values(self):
        """Test all rejection action enum values exist."""
        assert HITLRejectionActionEnum.REJECT == "reject"
        assert HITLRejectionActionEnum.RETRY == "retry"

    def test_rejection_action_enum_count(self):
        """Test that enum has exactly 2 values."""
        assert len(HITLRejectionActionEnum) == 2

    def test_rejection_action_is_str_enum(self):
        """Test that rejection action enum is a string enum."""
        assert isinstance(HITLRejectionActionEnum.REJECT, str)
        assert HITLRejectionActionEnum.REJECT.value == "reject"


class TestHITLWebhookEventEnum:
    """Test cases for HITLWebhookEventEnum."""

    def test_all_webhook_event_values(self):
        """Test all webhook event enum values exist."""
        assert HITLWebhookEventEnum.GATE_REACHED == "gate_reached"
        assert HITLWebhookEventEnum.GATE_APPROVED == "gate_approved"
        assert HITLWebhookEventEnum.GATE_REJECTED == "gate_rejected"
        assert HITLWebhookEventEnum.GATE_TIMEOUT == "gate_timeout"

    def test_webhook_event_enum_count(self):
        """Test that enum has exactly 4 values."""
        assert len(HITLWebhookEventEnum) == 4

    def test_webhook_event_is_str_enum(self):
        """Test that webhook event enum is a string enum."""
        assert isinstance(HITLWebhookEventEnum.GATE_REACHED, str)
        assert HITLWebhookEventEnum.GATE_REACHED.value == "gate_reached"


class TestCrossSchemaValidation:
    """Test cross-schema validation and consistency."""

    def test_approval_response_accepts_all_status_values(self):
        """Test that approval response accepts all status enum values."""
        now = datetime.now(timezone.utc)
        base_data = {
            "id": 1,
            "execution_id": "exec_12345",
            "flow_id": "flow_67890",
            "gate_node_id": "gate_001",
            "crew_sequence": 1,
            "gate_config": {"message": "Test"},
            "created_at": now,
            "group_id": "group_abc",
        }

        for status in HITLApprovalStatusEnum:
            data = {**base_data, "status": status}
            response = HITLApprovalResponse(**data)
            assert response.status == status

    def test_reject_request_accepts_all_rejection_actions(self):
        """Test that reject request accepts all rejection action values."""
        for action in HITLRejectionActionEnum:
            request = HITLRejectRequest(reason="Test reason", action=action)
            assert request.action == action

    def test_webhook_base_accepts_all_event_types(self):
        """Test that webhook base accepts all event types."""
        all_events = list(HITLWebhookEventEnum)
        webhook = HITLWebhookBase(
            name="All Events Webhook",
            url="https://example.com/webhook",
            events=all_events,
        )
        assert len(webhook.events) == len(HITLWebhookEventEnum)

    def test_action_response_accepts_all_status_values(self):
        """Test that action response accepts all status enum values."""
        for status in HITLApprovalStatusEnum:
            response = HITLActionResponse(
                success=True, approval_id=1, status=status, message="Test"
            )
            assert response.status == status
