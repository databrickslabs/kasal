"""ExecutionResponse and ExecutionCreateResponse."""

from datetime import datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.execution import ExecutionCreateResponse, ExecutionResponse


class TestExecutionResponse:
    """Test cases for ExecutionResponse schema."""

    def test_valid_execution_response_minimal(self):
        """Test ExecutionResponse with minimal required fields."""
        now = datetime.now()
        response_data = {
            "execution_id": "exec_response_123",
            "status": "completed",
            "created_at": now,
        }
        response = ExecutionResponse(**response_data)
        assert response.execution_id == "exec_response_123"
        assert response.status == "completed"
        assert response.created_at == now
        # Check optional fields have default values
        assert response.id is None
        assert response.flow_id is None
        assert response.crew_id is None

    def test_valid_execution_response_full(self):
        """Test ExecutionResponse with all fields."""
        now = datetime.now()
        started = datetime(2023, 1, 1, 10, 0, 0)
        completed = datetime(2023, 1, 1, 10, 30, 0)
        flow_id_str = str(uuid4())
        crew_id_str = str(uuid4())

        response_data = {
            "execution_id": "exec_full_456",
            "status": "completed",
            "created_at": now,
            "result": {"final_output": "Analysis complete"},
            "error": None,
            "run_name": "Quarterly Analysis",
            "id": 789,
            "flow_id": flow_id_str,
            # A UUID, like flow_id: crews are keyed by UUID, so the int this
            # once asserted was a value the field could never hold.
            "crew_id": crew_id_str,
            "execution_key": "quarterly_2023_q4",
            "started_at": started,
            "completed_at": completed,
            "updated_at": now,
            "execution_inputs": {"dataset": "q4_sales.csv"},
            "execution_outputs": {"report": "q4_analysis.pdf"},
            "execution_config": {"model": "databricks-llama-4-maverick"},
            "group_email": "analyst@company.com",
        }
        response = ExecutionResponse(**response_data)

        assert response.execution_id == "exec_full_456"
        assert response.id == 789
        assert response.flow_id == flow_id_str
        assert response.crew_id == crew_id_str
        assert response.execution_key == "quarterly_2023_q4"
        assert response.started_at == started
        assert response.completed_at == completed
        assert response.execution_inputs == {"dataset": "q4_sales.csv"}
        assert response.execution_outputs == {"report": "q4_analysis.pdf"}
        assert response.group_email == "analyst@company.com"

    def test_execution_response_config(self):
        """Test ExecutionResponse model configuration."""
        # Verify model config is set correctly
        assert hasattr(ExecutionResponse, "model_config")
        assert ExecutionResponse.model_config.get("from_attributes") is True

    def test_execution_response_datetime_conversion(self):
        """Test ExecutionResponse with datetime string conversion."""
        response_data = {
            "execution_id": "exec_datetime_test",
            "status": "running",
            "created_at": "2023-01-01T12:00:00",
            "started_at": "2023-01-01T12:05:00",
            "updated_at": "2023-01-01T12:10:00",
        }
        response = ExecutionResponse(**response_data)
        assert isinstance(response.created_at, datetime)
        assert isinstance(response.started_at, datetime)
        assert isinstance(response.updated_at, datetime)


class TestExecutionCreateResponse:
    """Test cases for ExecutionCreateResponse schema."""

    def test_valid_execution_create_response(self):
        """Test ExecutionCreateResponse with valid data."""
        response_data = {
            "execution_id": "create_exec_123",
            "status": "pending",
            "run_name": "New Data Analysis",
        }
        response = ExecutionCreateResponse(**response_data)
        assert response.execution_id == "create_exec_123"
        assert response.status == "pending"
        assert response.run_name == "New Data Analysis"

    def test_execution_create_response_missing_required_fields(self):
        """Test ExecutionCreateResponse validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            ExecutionCreateResponse(execution_id="test")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "status" in missing_fields

    def test_execution_create_response_optional_run_name(self):
        """Test ExecutionCreateResponse with optional run_name."""
        response_data = {"execution_id": "create_exec_456", "status": "pending"}
        response = ExecutionCreateResponse(**response_data)
        assert response.run_name is None
