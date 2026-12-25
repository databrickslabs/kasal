"""
Unit tests for execution logs schemas.

Tests the functionality of Pydantic schemas for execution log operations
including validation, serialization, and field constraints.
"""

import pytest
from pydantic import ValidationError

from src.schemas.execution_logs import (
    ExecutionLogResponse,
    ExecutionLogsResponse,
)


class TestExecutionLogResponse:
    """Test cases for ExecutionLogResponse schema."""

    def test_valid_execution_log_response(self):
        """Test ExecutionLogResponse with valid data."""
        response_data = {
            "content": "Task completed successfully",
            "timestamp": "2023-01-01T14:30:00Z",
        }
        log_response = ExecutionLogResponse(**response_data)
        assert log_response.content == "Task completed successfully"
        assert log_response.timestamp == "2023-01-01T14:30:00Z"

    def test_execution_log_response_missing_fields(self):
        """Test ExecutionLogResponse validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            ExecutionLogResponse(content="Test content")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "timestamp" in missing_fields

        with pytest.raises(ValidationError) as exc_info:
            ExecutionLogResponse(timestamp="2023-01-01T12:00:00Z")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "content" in missing_fields

    def test_execution_log_response_empty_content(self):
        """Test ExecutionLogResponse with empty content."""
        response_data = {"content": "", "timestamp": "2023-01-01T14:30:00Z"}
        log_response = ExecutionLogResponse(**response_data)
        assert log_response.content == ""

    def test_execution_log_response_various_timestamps(self):
        """Test ExecutionLogResponse with various timestamp formats."""
        timestamps = [
            "2023-01-01T12:00:00Z",
            "2023-12-31T23:59:59Z",
            "2023-06-15T09:30:45.123Z",
            "2023-01-01T00:00:00.000000Z",
        ]

        for timestamp in timestamps:
            response_data = {"content": f"Log for {timestamp}", "timestamp": timestamp}
            log_response = ExecutionLogResponse(**response_data)
            assert log_response.timestamp == timestamp

    def test_execution_log_response_json_content(self):
        """Test ExecutionLogResponse with JSON-like content."""
        json_content = '{"status": "success", "processed_items": 150, "errors": []}'
        response_data = {"content": json_content, "timestamp": "2023-01-01T14:30:00Z"}
        log_response = ExecutionLogResponse(**response_data)
        assert log_response.content == json_content


class TestExecutionLogsResponse:
    """Test cases for ExecutionLogsResponse schema."""

    def test_valid_execution_logs_response_empty(self):
        """Test ExecutionLogsResponse with empty logs list."""
        response_data = {"logs": []}
        logs_response = ExecutionLogsResponse(**response_data)
        assert logs_response.logs == []
        assert len(logs_response.logs) == 0

    def test_valid_execution_logs_response_single_log(self):
        """Test ExecutionLogsResponse with single log."""
        log_data = {"content": "Single log entry", "timestamp": "2023-01-01T12:00:00Z"}
        response_data = {"logs": [log_data]}
        logs_response = ExecutionLogsResponse(**response_data)
        assert len(logs_response.logs) == 1
        assert logs_response.logs[0].content == "Single log entry"
        assert logs_response.logs[0].timestamp == "2023-01-01T12:00:00Z"

    def test_valid_execution_logs_response_multiple_logs(self):
        """Test ExecutionLogsResponse with multiple logs."""
        logs_data = [
            {"content": "Starting execution", "timestamp": "2023-01-01T12:00:00Z"},
            {"content": "Processing data", "timestamp": "2023-01-01T12:05:00Z"},
            {"content": "Execution completed", "timestamp": "2023-01-01T12:10:00Z"},
        ]
        response_data = {"logs": logs_data}
        logs_response = ExecutionLogsResponse(**response_data)
        assert len(logs_response.logs) == 3
        assert logs_response.logs[0].content == "Starting execution"
        assert logs_response.logs[1].content == "Processing data"
        assert logs_response.logs[2].content == "Execution completed"

    def test_execution_logs_response_missing_logs_field(self):
        """Test ExecutionLogsResponse validation with missing logs field."""
        with pytest.raises(ValidationError) as exc_info:
            ExecutionLogsResponse()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "logs" in missing_fields

    def test_execution_logs_response_invalid_log_structure(self):
        """Test ExecutionLogsResponse with invalid log structure."""
        # Missing content in one log
        invalid_logs_data = [
            {"content": "Valid log", "timestamp": "2023-01-01T12:00:00Z"},
            {"timestamp": "2023-01-01T12:05:00Z"},  # Missing content
        ]
        response_data = {"logs": invalid_logs_data}
        with pytest.raises(ValidationError) as exc_info:
            ExecutionLogsResponse(**response_data)

        errors = exc_info.value.errors()
        assert any("content" in str(error) for error in errors)

    def test_execution_logs_response_large_list(self):
        """Test ExecutionLogsResponse with large list of logs."""
        logs_data = []
        for i in range(1000):
            logs_data.append(
                {
                    "content": f"Log entry {i}",
                    "timestamp": f"2023-01-01T{i % 24:02d}:{i % 60:02d}:00Z",
                }
            )

        response_data = {"logs": logs_data}
        logs_response = ExecutionLogsResponse(**response_data)
        assert len(logs_response.logs) == 1000
        assert logs_response.logs[0].content == "Log entry 0"
        assert logs_response.logs[999].content == "Log entry 999"


class TestSchemaIntegration:
    """Integration tests for execution logs schema interactions."""

    def test_timestamp_ordering(self):
        """Test logs with timestamp ordering scenarios."""
        # Logs with timestamps in different orders
        unordered_logs = [
            ExecutionLogResponse(content="Log 3", timestamp="2023-01-01T12:30:00Z"),
            ExecutionLogResponse(content="Log 1", timestamp="2023-01-01T12:10:00Z"),
            ExecutionLogResponse(content="Log 2", timestamp="2023-01-01T12:20:00Z"),
        ]

        logs_response = ExecutionLogsResponse(logs=unordered_logs)

        # Verify logs are stored as provided (no automatic sorting)
        assert logs_response.logs[0].content == "Log 3"
        assert logs_response.logs[1].content == "Log 1"
        assert logs_response.logs[2].content == "Log 2"

        # Verify timestamps are preserved
        assert logs_response.logs[0].timestamp == "2023-01-01T12:30:00Z"
        assert logs_response.logs[1].timestamp == "2023-01-01T12:10:00Z"
        assert logs_response.logs[2].timestamp == "2023-01-01T12:20:00Z"
