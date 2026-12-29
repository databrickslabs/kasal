"""HITLApproval model: computed properties, can_be_approved_by and edge cases."""

from datetime import datetime, timedelta, timezone

from src.models.hitl_approval import HITLApproval, HITLTimeoutAction


class TestHITLApprovalProperties:
    """Test cases for HITLApproval model properties."""

    def test_is_expired_false_when_not_expired(self):
        """Test is_expired returns False when not expired."""
        future = datetime.now(timezone.utc) + timedelta(hours=1)
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            expires_at=future,
        )
        assert approval.is_expired is False

    def test_is_expired_true_when_expired(self):
        """Test is_expired returns True when expired."""
        past = datetime.now(timezone.utc) - timedelta(hours=1)
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            expires_at=past,
        )
        assert approval.is_expired is True

    def test_is_expired_false_when_expires_at_none(self):
        """Test is_expired returns False when expires_at is None."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            expires_at=None,
            gate_config={},  # Prevent auto-calculation
        )
        # Force expires_at to None after __init__
        approval.expires_at = None
        assert approval.is_expired is False

    def test_is_expired_boundary_just_expired(self):
        """Test is_expired at the boundary (just expired)."""
        # Set to just before current time
        just_past = datetime.now(timezone.utc) - timedelta(seconds=1)
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            expires_at=just_past,
        )
        assert approval.is_expired is True

    def test_timeout_action_from_gate_config(self):
        """Test timeout_action property returns value from gate_config."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"timeout_action": "fail"},
        )
        assert approval.timeout_action == "fail"

    def test_timeout_action_default(self):
        """Test timeout_action property returns default when not in gate_config."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={},
        )
        assert approval.timeout_action == HITLTimeoutAction.AUTO_REJECT

    def test_message_from_gate_config(self):
        """Test message property returns value from gate_config."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"message": "Custom approval message"},
        )
        assert approval.message == "Custom approval message"

    def test_message_default(self):
        """Test message property returns default when not in gate_config."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={},
        )
        assert approval.message == "Approval required to proceed"

    def test_allowed_approvers_from_gate_config(self):
        """Test allowed_approvers property returns value from gate_config."""
        approvers = ["admin@example.com", "manager@example.com"]
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"allowed_approvers": approvers},
        )
        assert approval.allowed_approvers == approvers

    def test_allowed_approvers_default(self):
        """Test allowed_approvers property returns empty list when not set."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={},
        )
        assert approval.allowed_approvers == []

    def test_allowed_approvers_returns_empty_for_none(self):
        """Test allowed_approvers property returns empty list when None."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"allowed_approvers": None},
        )
        assert approval.allowed_approvers == []


class TestCanBeApprovedBy:
    """Test cases for can_be_approved_by method."""

    def test_anyone_can_approve_when_no_restrictions(self):
        """Test that anyone can approve when allowed_approvers is empty."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={},
        )
        assert approval.can_be_approved_by("anyone@example.com") is True
        assert approval.can_be_approved_by("random@company.org") is True

    def test_allowed_user_can_approve(self):
        """Test that allowed user can approve."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={
                "allowed_approvers": ["admin@example.com", "manager@example.com"]
            },
        )
        assert approval.can_be_approved_by("admin@example.com") is True
        assert approval.can_be_approved_by("manager@example.com") is True

    def test_non_allowed_user_cannot_approve(self):
        """Test that non-allowed user cannot approve."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"allowed_approvers": ["admin@example.com"]},
        )
        assert approval.can_be_approved_by("random@example.com") is False
        assert approval.can_be_approved_by("other@company.org") is False

    def test_case_insensitive_comparison(self):
        """Test that email comparison is case insensitive."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"allowed_approvers": ["Admin@Example.COM"]},
        )
        assert approval.can_be_approved_by("admin@example.com") is True
        assert approval.can_be_approved_by("ADMIN@EXAMPLE.COM") is True
        assert approval.can_be_approved_by("Admin@Example.Com") is True

    def test_empty_approvers_list(self):
        """Test that empty list allows anyone."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"allowed_approvers": []},
        )
        assert approval.can_be_approved_by("anyone@example.com") is True

    def test_single_approver(self):
        """Test with a single allowed approver."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={"allowed_approvers": ["the.one@example.com"]},
        )
        assert approval.can_be_approved_by("the.one@example.com") is True
        assert approval.can_be_approved_by("not.the.one@example.com") is False


class TestHITLApprovalEdgeCases:
    """Test edge cases and boundary conditions for HITLApproval."""

    def test_very_long_previous_crew_output(self):
        """Test with very long previous_crew_output."""
        long_output = "x" * 100000
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            previous_crew_output=long_output,
        )
        assert len(approval.previous_crew_output) == 100000

    def test_complex_flow_state_snapshot(self):
        """Test with complex nested flow_state_snapshot."""
        complex_state = {
            "nested": {"deep": {"values": [1, 2, 3], "data": {"key": "value"}}},
            "list": [{"item": 1}, {"item": 2}],
        }
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            flow_state_snapshot=complex_state,
        )
        assert approval.flow_state_snapshot == complex_state

    def test_crew_sequence_zero(self):
        """Test with crew_sequence of 0."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=0,
            group_id="group_abc",
        )
        assert approval.crew_sequence == 0

    def test_crew_sequence_large_number(self):
        """Test with large crew_sequence number."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=9999,
            group_id="group_abc",
        )
        assert approval.crew_sequence == 9999

    def test_special_characters_in_strings(self):
        """Test with special characters in string fields."""
        approval = HITLApproval(
            execution_id="exec_12345!@#$%",
            flow_id="flow_67890-special",
            gate_node_id="gate_001_test",
            crew_sequence=1,
            group_id="group_abc/def",
            previous_crew_name="Crew with 'quotes' and \"double quotes\"",
            previous_crew_output="Output with\nnewlines\tand\ttabs",
            approval_comment="Unicode: test",
        )
        assert "'" in approval.previous_crew_name
        assert "\n" in approval.previous_crew_output

    def test_empty_gate_config_properties(self):
        """Test that properties handle empty gate_config gracefully."""
        approval = HITLApproval(
            execution_id="exec_12345",
            flow_id="flow_67890",
            gate_node_id="gate_001",
            crew_sequence=1,
            group_id="group_abc",
            gate_config={},
        )
        # All properties should return defaults without error
        assert approval.message == "Approval required to proceed"
        assert approval.timeout_action == HITLTimeoutAction.AUTO_REJECT
        assert approval.allowed_approvers == []
