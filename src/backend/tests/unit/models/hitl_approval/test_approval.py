"""HITLApproval model: status and action constants, columns, relationships and assignments."""

from datetime import datetime, timedelta, timezone

from src.models.hitl_approval import (
    HITLApproval,
    HITLApprovalStatus,
    HITLRejectionAction,
    HITLTimeoutAction,
)


class TestHITLApprovalStatus:
    """Test cases for HITLApprovalStatus constants."""

    def test_pending_status(self):
        """Test PENDING status constant."""
        assert HITLApprovalStatus.PENDING == "pending"

    def test_approved_status(self):
        """Test APPROVED status constant."""
        assert HITLApprovalStatus.APPROVED == "approved"

    def test_rejected_status(self):
        """Test REJECTED status constant."""
        assert HITLApprovalStatus.REJECTED == "rejected"

    def test_timeout_status(self):
        """Test TIMEOUT status constant."""
        assert HITLApprovalStatus.TIMEOUT == "timeout"

    def test_retry_status(self):
        """Test RETRY status constant."""
        assert HITLApprovalStatus.RETRY == "retry"

    def test_all_status_values_are_strings(self):
        """Test that all status values are strings."""
        assert isinstance(HITLApprovalStatus.PENDING, str)
        assert isinstance(HITLApprovalStatus.APPROVED, str)
        assert isinstance(HITLApprovalStatus.REJECTED, str)
        assert isinstance(HITLApprovalStatus.TIMEOUT, str)
        assert isinstance(HITLApprovalStatus.RETRY, str)


class TestHITLTimeoutAction:
    """Test cases for HITLTimeoutAction constants."""

    def test_auto_reject_action(self):
        """Test AUTO_REJECT action constant."""
        assert HITLTimeoutAction.AUTO_REJECT == "auto_reject"

    def test_fail_action(self):
        """Test FAIL action constant."""
        assert HITLTimeoutAction.FAIL == "fail"


class TestHITLRejectionAction:
    """Test cases for HITLRejectionAction constants."""

    def test_reject_action(self):
        """Test REJECT action constant."""
        assert HITLRejectionAction.REJECT == "reject"

    def test_retry_action(self):
        """Test RETRY action constant."""
        assert HITLRejectionAction.RETRY == "retry"


class TestHITLApprovalModel:
    """Test cases for HITLApproval model."""

    def test_creation_minimal(self):
        """Test basic HITLApproval model creation with minimal required fields."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        assert approval.execution_id == "exec_12345"
        assert approval.flow_id == "flow_67890"
        assert approval.gate_node_id == "gate_001"
        assert approval.crew_sequence == 1
        assert approval.group_id == "group_abc"
        # Default values set by __init__
        assert approval.status == HITLApprovalStatus.PENDING
        assert approval.gate_config == {}
        assert approval.flow_state_snapshot == {}
        assert approval.webhook_sent is False
        assert approval.created_at is not None

    def test_creation_with_all_fields(self):
        """Test HITLApproval model creation with all fields."""
        now = datetime.now(timezone.utc)
        expires = now + timedelta(hours=2)
        gate_config = {
            "message": "Review the output",
            "timeout_seconds": 7200,
            "timeout_action": "auto_reject",
            "require_comment": True,
            "allowed_approvers": ["admin@example.com"],
        }
        flow_state = {"key": "value", "step": 1}

        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=2,
            group_id="group_abc",
            status=HITLApprovalStatus.APPROVED,
            gate_config=gate_config,
            previous_crew_name="Research Crew",
            previous_crew_output="Research findings...",
            flow_state_snapshot=flow_state,
            responded_by="user@example.com",
            responded_at=now,
            approval_comment="Looks great!",
            rejection_reason=None,
            rejection_action=None,
            expires_at=expires,
            webhook_sent=True,
            webhook_sent_at=now,
            webhook_response={"status": "ok"},
            created_at=now,
        )

        assert approval.status == HITLApprovalStatus.APPROVED
        assert approval.gate_config == gate_config
        assert approval.previous_crew_name == "Research Crew"
        assert approval.previous_crew_output == "Research findings..."
        assert approval.flow_state_snapshot == flow_state
        assert approval.responded_by == "user@example.com"
        assert approval.responded_at == now
        assert approval.approval_comment == "Looks great!"
        assert approval.webhook_sent is True

    def test_default_status(self):
        """Test that status defaults to PENDING."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        assert approval.status == HITLApprovalStatus.PENDING

    def test_default_gate_config(self):
        """Test that gate_config defaults to empty dict."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        assert approval.gate_config == {}

    def test_default_flow_state_snapshot(self):
        """Test that flow_state_snapshot defaults to empty dict."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        assert approval.flow_state_snapshot == {}

    def test_default_webhook_sent(self):
        """Test that webhook_sent defaults to False."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        assert approval.webhook_sent is False

    def test_created_at_auto_set(self):
        """Test that created_at is automatically set."""
        before = datetime.now(timezone.utc)
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        after = datetime.now(timezone.utc)

        assert approval.created_at is not None
        assert before <= approval.created_at <= after

    def test_expires_at_calculated_from_gate_config(self):
        """Test that expires_at is calculated from gate_config timeout_seconds."""
        timeout_seconds = 3600
        gate_config = {"timeout_seconds": timeout_seconds}

        before = datetime.now(timezone.utc)
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config=gate_config,
        )
        after = datetime.now(timezone.utc)

        assert approval.expires_at is not None
        expected_min = before + timedelta(seconds=timeout_seconds)
        expected_max = after + timedelta(seconds=timeout_seconds)
        assert expected_min <= approval.expires_at <= expected_max

    def test_expires_at_not_calculated_if_already_set(self):
        """Test that expires_at is not recalculated if already set."""
        custom_expires = datetime(2030, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        gate_config = {"timeout_seconds": 3600}

        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config=gate_config,
            expires_at=custom_expires,
        )

        assert approval.expires_at == custom_expires

    def test_table_name(self):
        """Test that the table name is correct."""
        assert HITLApproval.__tablename__ == "hitl_approvals"

    def test_column_indexes(self):
        """Test that important columns have indexes."""
        table = HITLApproval.__table__
        # Check indexed columns
        assert table.columns["id"].index is True
        assert table.columns["execution_id"].index is True
        assert table.columns["flow_id"].index is True
        assert table.columns["gate_node_id"].index is True
        assert table.columns["status"].index is True
        assert table.columns["expires_at"].index is True
        assert table.columns["group_id"].index is True

    def test_column_defaults(self):
        """Test that column defaults are configured correctly."""
        table = HITLApproval.__table__
        assert table.columns["status"].default.arg == HITLApprovalStatus.PENDING
        assert table.columns["webhook_sent"].default.arg is False


class TestHITLApprovalRelationships:
    """Test cases for HITLApproval relationships."""

    def test_execution_relationship_defined(self):
        """Test that execution relationship is defined."""
        # Check that the relationship property exists
        assert hasattr(HITLApproval, "execution")

    def test_relationship_configuration(self):
        """Test that relationship is correctly configured."""
        from sqlalchemy.inspection import inspect

        mapper = inspect(HITLApproval)
        relationships = mapper.relationships

        # The execution relationship should exist
        assert "execution" in relationships.keys()

        # Verify it points to ExecutionHistory
        execution_rel = relationships["execution"]
        assert execution_rel.argument == "ExecutionHistory"


class TestHITLApprovalStatusTransitions:
    """Test status value assignments for HITLApproval."""

    def test_set_status_to_approved(self):
        """Test setting status to APPROVED."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        approval.status = HITLApprovalStatus.APPROVED
        assert approval.status == HITLApprovalStatus.APPROVED

    def test_set_status_to_rejected(self):
        """Test setting status to REJECTED."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        approval.status = HITLApprovalStatus.REJECTED
        assert approval.status == HITLApprovalStatus.REJECTED

    def test_set_status_to_timeout(self):
        """Test setting status to TIMEOUT."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        approval.status = HITLApprovalStatus.TIMEOUT
        assert approval.status == HITLApprovalStatus.TIMEOUT

    def test_set_status_to_retry(self):
        """Test setting status to RETRY."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        approval.status = HITLApprovalStatus.RETRY
        assert approval.status == HITLApprovalStatus.RETRY


class TestHITLApprovalRejectionActions:
    """Test rejection action assignments for HITLApproval."""

    def test_set_rejection_action_reject(self):
        """Test setting rejection_action to REJECT."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        approval.rejection_action = HITLRejectionAction.REJECT
        assert approval.rejection_action == HITLRejectionAction.REJECT

    def test_set_rejection_action_retry(self):
        """Test setting rejection_action to RETRY."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )
        approval.rejection_action = HITLRejectionAction.RETRY
        assert approval.rejection_action == HITLRejectionAction.RETRY


class TestHITLApprovalWebhookTracking:
    """Test webhook tracking fields in HITLApproval."""

    def test_webhook_sent_tracking(self):
        """Test webhook_sent tracking."""
        now = datetime.now(timezone.utc)
        response = {"status": 200, "message": "ok"}

        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
        )

        # Simulate webhook being sent
        approval.webhook_sent = True
        approval.webhook_sent_at = now
        approval.webhook_response = response

        assert approval.webhook_sent is True
        assert approval.webhook_sent_at == now
        assert approval.webhook_response == response

    def test_webhook_response_complex_data(self):
        """Test webhook_response with complex JSON data."""
        complex_response = {
            "status": 200,
            "headers": {"content-type": "application/json"},
            "body": {"message": "success", "data": [1, 2, 3]},
        }

        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            webhook_response=complex_response,
        )

        assert approval.webhook_response == complex_response
