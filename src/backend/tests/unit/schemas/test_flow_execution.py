"""
Unit tests for flow execution schemas.

Tests the functionality of Pydantic schemas for flow execution operations
including validation, serialization, and field constraints.
"""

from src.schemas.flow_execution import (
    FlowExecutionStatus,
)


class TestFlowExecutionStatus:
    """Test cases for FlowExecutionStatus enum."""

    def test_flow_execution_status_values(self):
        """Test FlowExecutionStatus enum values."""
        assert FlowExecutionStatus.PENDING == "pending"
        assert FlowExecutionStatus.PREPARING == "preparing"
        assert FlowExecutionStatus.RUNNING == "running"
        assert FlowExecutionStatus.COMPLETED == "completed"
        assert FlowExecutionStatus.FAILED == "failed"

    def test_flow_execution_status_all_values(self):
        """Test that all expected FlowExecutionStatus values are present."""
        # Includes HITL status for waiting_for_approval
        expected_values = {
            "pending",
            "preparing",
            "running",
            "completed",
            "failed",
            "waiting_for_approval",
        }
        actual_values = {status.value for status in FlowExecutionStatus}
        assert actual_values == expected_values

    def test_flow_execution_status_iteration(self):
        """Test iterating over FlowExecutionStatus."""
        statuses = list(FlowExecutionStatus)
        assert len(statuses) == 6  # 5 original + 1 HITL status
        assert FlowExecutionStatus.PENDING in statuses
        assert FlowExecutionStatus.PREPARING in statuses
        assert FlowExecutionStatus.RUNNING in statuses
        assert FlowExecutionStatus.COMPLETED in statuses
        assert FlowExecutionStatus.FAILED in statuses
        assert FlowExecutionStatus.WAITING_FOR_APPROVAL in statuses

    def test_flow_execution_status_string_inheritance(self):
        """Test that FlowExecutionStatus inherits from str."""
        assert isinstance(FlowExecutionStatus.PENDING, str)
        assert isinstance(FlowExecutionStatus.RUNNING, str)
        assert isinstance(FlowExecutionStatus.COMPLETED, str)
