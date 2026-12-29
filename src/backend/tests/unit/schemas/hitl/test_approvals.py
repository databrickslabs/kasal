"""HITL approval schemas: approval record, approve/reject requests, run status."""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.schemas.hitl import (
    ExecutionHITLStatus,
    HITLActionResponse,
    HITLApprovalBase,
    HITLApprovalListResponse,
    HITLApprovalResponse,
    HITLApprovalStatusEnum,
    HITLApproveRequest,
    HITLRejectionActionEnum,
    HITLRejectRequest,
)


class TestHITLApprovalBase:
    """Test cases for HITLApprovalBase schema."""

    def test_valid_approval_base(self):
        """Test HITLApprovalBase with all required fields."""
        data = {
            "execution_id": "exec_12345",
            "flow_id": "flow_67890",
            "gate_node_id": "gate_001",
            "crew_sequence": 1,
        }
        approval = HITLApprovalBase(**data)
        assert approval.execution_id == "exec_12345"
        assert approval.flow_id == "flow_67890"
        assert approval.gate_node_id == "gate_001"
        assert approval.crew_sequence == 1

    def test_missing_execution_id(self):
        """Test that execution_id is required."""
        with pytest.raises(ValidationError) as exc_info:
            HITLApprovalBase(
                flow_id="flow_67890", gate_node_id="gate_001", crew_sequence=1
            )
        assert "execution_id" in str(exc_info.value)

    def test_missing_flow_id(self):
        """Test that flow_id is required."""
        with pytest.raises(ValidationError) as exc_info:
            HITLApprovalBase(
                execution_id="exec_12345", gate_node_id="gate_001", crew_sequence=1
            )
        assert "flow_id" in str(exc_info.value)

    def test_missing_gate_node_id(self):
        """Test that gate_node_id is required."""
        with pytest.raises(ValidationError) as exc_info:
            HITLApprovalBase(
                execution_id="exec_12345", flow_id="flow_67890", crew_sequence=1
            )
        assert "gate_node_id" in str(exc_info.value)

    def test_missing_crew_sequence(self):
        """Test that crew_sequence is required."""
        with pytest.raises(ValidationError) as exc_info:
            HITLApprovalBase(
                execution_id="exec_12345", flow_id="flow_67890", gate_node_id="gate_001"
            )
        assert "crew_sequence" in str(exc_info.value)

    def test_serialization(self):
        """Test HITLApprovalBase serialization."""
        approval = HITLApprovalBase(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=2,
        )
        data = approval.model_dump()
        assert data["execution_id"] == "exec_12345"
        assert data["flow_id"] == "flow_67890"
        assert data["gate_node_id"] == "gate_001"
        assert data["crew_sequence"] == 2


class TestHITLApprovalResponse:
    """Test cases for HITLApprovalResponse schema."""

    def test_valid_pending_response(self):
        """Test HITLApprovalResponse for a pending approval."""
        now = datetime.now(timezone.utc)
        data = {
            "id": 1,
            "execution_id": "exec_12345",
            "flow_id": "flow_67890",
            "gate_node_id": "gate_001",
            "crew_sequence": 1,
            "status": HITLApprovalStatusEnum.PENDING,
            "gate_config": {"message": "Approval needed", "timeout_seconds": 3600},
            "previous_crew_name": None,
            "previous_crew_output": None,
            "flow_state_snapshot": None,
            "responded_by": None,
            "responded_at": None,
            "approval_comment": None,
            "rejection_reason": None,
            "rejection_action": None,
            "expires_at": now,
            "is_expired": False,
            "created_at": now,
            "group_id": "group_abc",
        }
        response = HITLApprovalResponse(**data)
        assert response.id == 1
        assert response.status == HITLApprovalStatusEnum.PENDING
        assert response.is_expired is False

    def test_valid_approved_response(self):
        """Test HITLApprovalResponse for an approved approval."""
        now = datetime.now(timezone.utc)
        data = {
            "id": 2,
            "execution_id": "exec_12345",
            "flow_id": "flow_67890",
            "gate_node_id": "gate_001",
            "crew_sequence": 1,
            "status": HITLApprovalStatusEnum.APPROVED,
            "gate_config": {"message": "Approval needed"},
            "responded_by": "user@example.com",
            "responded_at": now,
            "approval_comment": "Looks good!",
            "created_at": now,
            "group_id": "group_abc",
        }
        response = HITLApprovalResponse(**data)
        assert response.status == HITLApprovalStatusEnum.APPROVED
        assert response.responded_by == "user@example.com"
        assert response.approval_comment == "Looks good!"

    def test_valid_rejected_response(self):
        """Test HITLApprovalResponse for a rejected approval."""
        now = datetime.now(timezone.utc)
        data = {
            "id": 3,
            "execution_id": "exec_12345",
            "flow_id": "flow_67890",
            "gate_node_id": "gate_001",
            "crew_sequence": 1,
            "status": HITLApprovalStatusEnum.REJECTED,
            "gate_config": {"message": "Approval needed"},
            "responded_by": "admin@example.com",
            "responded_at": now,
            "rejection_reason": "Quality not acceptable",
            "rejection_action": HITLRejectionActionEnum.RETRY,
            "created_at": now,
            "group_id": "group_abc",
        }
        response = HITLApprovalResponse(**data)
        assert response.status == HITLApprovalStatusEnum.REJECTED
        assert response.rejection_reason == "Quality not acceptable"
        assert response.rejection_action == HITLRejectionActionEnum.RETRY

    def test_from_attributes_config(self):
        """Test that from_attributes is enabled for ORM conversion."""
        assert HITLApprovalResponse.model_config.get("from_attributes") is True

    def test_inherits_from_base(self):
        """Test that HITLApprovalResponse inherits from HITLApprovalBase."""
        assert issubclass(HITLApprovalResponse, HITLApprovalBase)


class TestHITLApprovalListResponse:
    """Test cases for HITLApprovalListResponse schema."""

    def test_valid_list_response(self):
        """Test HITLApprovalListResponse with items."""
        now = datetime.now(timezone.utc)
        item = {
            "id": 1,
            "execution_id": "exec_12345",
            "flow_id": "flow_67890",
            "gate_node_id": "gate_001",
            "crew_sequence": 1,
            "status": HITLApprovalStatusEnum.PENDING,
            "gate_config": {"message": "Approval needed"},
            "created_at": now,
            "group_id": "group_abc",
        }
        data = {"items": [item], "total": 1, "limit": 10, "offset": 0}
        response = HITLApprovalListResponse(**data)
        assert len(response.items) == 1
        assert response.total == 1
        assert response.limit == 10
        assert response.offset == 0

    def test_empty_list_response(self):
        """Test HITLApprovalListResponse with empty items."""
        data = {"items": [], "total": 0, "limit": 10, "offset": 0}
        response = HITLApprovalListResponse(**data)
        assert len(response.items) == 0
        assert response.total == 0


class TestHITLApproveRequest:
    """Test cases for HITLApproveRequest schema."""

    def test_approve_without_comment(self):
        """Test approval request without comment."""
        request = HITLApproveRequest()
        assert request.comment is None

    def test_approve_with_comment(self):
        """Test approval request with comment."""
        request = HITLApproveRequest(comment="Approved after review")
        assert request.comment == "Approved after review"

    def test_comment_max_length(self):
        """Test that comment respects max length of 2000."""
        long_comment = "x" * 2001
        with pytest.raises(ValidationError) as exc_info:
            HITLApproveRequest(comment=long_comment)
        assert "comment" in str(exc_info.value).lower()

    def test_comment_max_length_valid(self):
        """Test comment at max length boundary."""
        comment = "x" * 2000
        request = HITLApproveRequest(comment=comment)
        assert len(request.comment) == 2000

    def test_extra_fields_forbidden(self):
        """Test that extra fields are forbidden."""
        with pytest.raises(ValidationError) as exc_info:
            HITLApproveRequest(comment="test", extra_field="value")
        assert "extra" in str(exc_info.value).lower()


class TestHITLRejectRequest:
    """Test cases for HITLRejectRequest schema."""

    def test_valid_reject_request(self):
        """Test valid rejection request with reason."""
        request = HITLRejectRequest(reason="Quality issues found")
        assert request.reason == "Quality issues found"
        assert request.action == HITLRejectionActionEnum.REJECT  # Default

    def test_reject_with_retry_action(self):
        """Test rejection request with retry action."""
        request = HITLRejectRequest(
            reason="Minor issues, please try again",
            action=HITLRejectionActionEnum.RETRY,
        )
        assert request.reason == "Minor issues, please try again"
        assert request.action == HITLRejectionActionEnum.RETRY

    def test_reason_required(self):
        """Test that reason is required."""
        with pytest.raises(ValidationError) as exc_info:
            HITLRejectRequest()
        assert "reason" in str(exc_info.value)

    def test_reason_min_length(self):
        """Test that reason has minimum length of 1."""
        with pytest.raises(ValidationError) as exc_info:
            HITLRejectRequest(reason="")
        assert "reason" in str(exc_info.value).lower()

    def test_reason_max_length(self):
        """Test that reason respects max length of 2000."""
        long_reason = "x" * 2001
        with pytest.raises(ValidationError) as exc_info:
            HITLRejectRequest(reason=long_reason)
        assert "reason" in str(exc_info.value).lower()

    def test_reason_max_length_valid(self):
        """Test reason at max length boundary."""
        reason = "x" * 2000
        request = HITLRejectRequest(reason=reason)
        assert len(request.reason) == 2000

    def test_extra_fields_forbidden(self):
        """Test that extra fields are forbidden."""
        with pytest.raises(ValidationError) as exc_info:
            HITLRejectRequest(reason="test", extra_field="value")
        assert "extra" in str(exc_info.value).lower()


class TestHITLActionResponse:
    """Test cases for HITLActionResponse schema."""

    def test_valid_action_response(self):
        """Test valid action response."""
        response = HITLActionResponse(
            success=True,
            approval_id=1,
            status=HITLApprovalStatusEnum.APPROVED,
            message="Approval submitted successfully",
            execution_resumed=True,
        )
        assert response.success is True
        assert response.approval_id == 1
        assert response.status == HITLApprovalStatusEnum.APPROVED
        assert response.message == "Approval submitted successfully"
        assert response.execution_resumed is True

    def test_execution_resumed_default(self):
        """Test that execution_resumed defaults to False."""
        response = HITLActionResponse(
            success=True,
            approval_id=1,
            status=HITLApprovalStatusEnum.APPROVED,
            message="Done",
        )
        assert response.execution_resumed is False

    def test_all_required_fields(self):
        """Test that all required fields must be provided."""
        with pytest.raises(ValidationError) as exc_info:
            HITLActionResponse(success=True)
        errors = str(exc_info.value)
        assert "approval_id" in errors or "status" in errors or "message" in errors


class TestExecutionHITLStatus:
    """Test cases for ExecutionHITLStatus schema."""

    def test_valid_status_no_pending(self):
        """Test status when no pending approval."""
        status = ExecutionHITLStatus(
            execution_id="exec_12345",
            has_pending_approval=False,
            pending_approval=None,
            approval_history=[],
            total_gates_passed=0,
        )
        assert status.execution_id == "exec_12345"
        assert status.has_pending_approval is False
        assert status.pending_approval is None
        assert status.approval_history == []
        assert status.total_gates_passed == 0

    def test_valid_status_with_pending(self):
        """Test status when there is a pending approval."""
        now = datetime.now(timezone.utc)
        pending = HITLApprovalResponse(
            id=1,
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            status=HITLApprovalStatusEnum.PENDING,
            gate_config={"message": "Approval needed"},
            created_at=now,
            group_id="group_abc",
        )
        status = ExecutionHITLStatus(
            execution_id="exec_12345",
            has_pending_approval=True,
            pending_approval=pending,
            approval_history=[],
            total_gates_passed=0,
        )
        assert status.has_pending_approval is True
        assert status.pending_approval is not None
        assert status.pending_approval.id == 1

    def test_default_values(self):
        """Test default values for optional fields."""
        status = ExecutionHITLStatus(
            execution_id="exec_12345", has_pending_approval=False
        )
        assert status.pending_approval is None
        assert status.approval_history == []
        assert status.total_gates_passed == 0
