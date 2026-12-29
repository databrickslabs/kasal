"""ScheduleResponse, ScheduleListResponse and ToggleResponse."""

from datetime import datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.schedule import ScheduleListResponse, ScheduleResponse, ToggleResponse
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestScheduleResponse:
    """Test cases for ScheduleResponse schema."""

    def test_valid_schedule_response(self):
        """Test ScheduleResponse with all required fields."""
        now = datetime.now()
        next_run = datetime(2023, 12, 25, 9, 0, 0)

        data = {
            "id": 1,
            "name": "response-schedule",
            "cron_expression": "0 9 * * *",
            "agents_yaml": {"response_agent": {"role": "responder"}},
            "tasks_yaml": {"response_task": {"description": "response task"}},
            "last_run_at": now,
            "next_run_at": next_run,
            "created_at": now,
            "updated_at": now,
        }
        response = ScheduleResponse(**data)
        assert response.id == 1
        assert response.name == "response-schedule"
        assert response.cron_expression == "0 9 * * *"
        assert response.last_run_at == now
        assert response.next_run_at == next_run
        assert response.created_at == now
        assert response.updated_at == now

        # Should inherit all base class defaults
        assert response.inputs == {}
        assert response.is_active is True
        assert response.model == DEFAULT_ENGINE_MODEL
        assert not hasattr(response, "planning")

    def test_schedule_response_config(self):
        """Test ScheduleResponse model config."""
        assert hasattr(ScheduleResponse, "model_config")
        assert ScheduleResponse.model_config["from_attributes"] is True

    def test_schedule_response_missing_fields(self):
        """Test ScheduleResponse validation with missing fields."""
        now = datetime.now()
        with pytest.raises(ValidationError) as exc_info:
            ScheduleResponse(
                name="incomplete-schedule",
                cron_expression="0 9 * * *",
                agents_yaml={},
                tasks_yaml={},
                created_at=now,
                updated_at=now,
            )

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "id" in missing_fields

    def test_schedule_response_optional_timestamps(self):
        """Test ScheduleResponse with optional timestamp fields."""
        now = datetime.now()
        data = {
            "id": 2,
            "name": "optional-schedule",
            "cron_expression": "0 12 * * *",
            "agents_yaml": {"agent": {"role": "test"}},
            "tasks_yaml": {"task": {"description": "test"}},
            "created_at": now,
            "updated_at": now,
        }
        response = ScheduleResponse(**data)
        assert response.id == 2
        assert response.last_run_at is None
        assert response.next_run_at is None

    def test_schedule_response_datetime_conversion(self):
        """Test ScheduleResponse with datetime string conversion."""
        data = {
            "id": 3,
            "name": "datetime-schedule",
            "cron_expression": "0 15 * * *",
            "agents_yaml": {"agent": {"role": "datetime"}},
            "tasks_yaml": {"task": {"description": "datetime test"}},
            "last_run_at": "2023-01-01T12:00:00",
            "next_run_at": "2023-01-02T12:00:00",
            "created_at": "2023-01-01T10:00:00",
            "updated_at": "2023-01-01T11:00:00",
        }
        response = ScheduleResponse(**data)
        assert response.id == 3
        assert isinstance(response.last_run_at, datetime)
        assert isinstance(response.next_run_at, datetime)
        assert isinstance(response.created_at, datetime)
        assert isinstance(response.updated_at, datetime)


class TestScheduleResponseFlowFields:
    """Test cases for ScheduleResponse flow fields."""

    def test_schedule_response_with_flow_fields(self):
        """Test ScheduleResponse with flow execution fields."""
        now = datetime.now()
        flow_uuid = uuid4()
        nodes = [{"id": "node1"}]
        edges = [{"source": "node1", "target": "node2"}]

        data = {
            "id": 1,
            "name": "flow-response",
            "cron_expression": "0 9 * * *",
            "execution_type": "flow",
            "flow_id": flow_uuid,
            "nodes": nodes,
            "edges": edges,
            "flow_config": {"checkpoint": True},
            "created_at": now,
            "updated_at": now,
        }
        response = ScheduleResponse(**data)

        assert response.execution_type == "flow"
        assert response.flow_id == flow_uuid
        assert response.nodes == nodes
        assert response.edges == edges
        assert response.flow_config["checkpoint"] is True

    def test_schedule_response_flow_fields_nullable(self):
        """Test ScheduleResponse flow fields are nullable."""
        now = datetime.now()
        data = {
            "id": 2,
            "name": "crew-response",
            "cron_expression": "0 10 * * *",
            "execution_type": "crew",
            "agents_yaml": {"agent": {"role": "test"}},
            "tasks_yaml": {"task": {"description": "test"}},
            "created_at": now,
            "updated_at": now,
        }
        response = ScheduleResponse(**data)

        assert response.flow_id is None
        assert response.nodes is None
        assert response.edges is None
        assert response.flow_config is None


class TestScheduleListResponse:
    """Test cases for ScheduleListResponse schema."""

    def test_valid_schedule_list_response(self):
        """Test ScheduleListResponse with all fields."""
        now = datetime.now()
        schedules = [
            ScheduleResponse(
                id=1,
                name="schedule-1",
                cron_expression="0 9 * * *",
                agents_yaml={"agent1": {"role": "agent1"}},
                tasks_yaml={"task1": {"description": "task1"}},
                created_at=now,
                updated_at=now,
            ),
            ScheduleResponse(
                id=2,
                name="schedule-2",
                cron_expression="0 17 * * *",
                agents_yaml={"agent2": {"role": "agent2"}},
                tasks_yaml={"task2": {"description": "task2"}},
                created_at=now,
                updated_at=now,
            ),
        ]

        data = {"schedules": schedules, "count": 2}
        list_response = ScheduleListResponse(**data)

        assert len(list_response.schedules) == 2
        assert list_response.count == 2
        assert list_response.schedules[0].name == "schedule-1"
        assert list_response.schedules[1].name == "schedule-2"

    def test_empty_schedule_list_response(self):
        """Test ScheduleListResponse with empty schedule list."""
        data = {"schedules": [], "count": 0}
        list_response = ScheduleListResponse(**data)
        assert len(list_response.schedules) == 0
        assert list_response.count == 0

    def test_schedule_list_response_missing_fields(self):
        """Test ScheduleListResponse validation with missing fields."""
        now = datetime.now()
        schedules = [
            ScheduleResponse(
                id=1,
                name="test-schedule",
                cron_expression="0 9 * * *",
                agents_yaml={},
                tasks_yaml={},
                created_at=now,
                updated_at=now,
            )
        ]

        with pytest.raises(ValidationError) as exc_info:
            ScheduleListResponse(schedules=schedules)

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "count" in missing_fields


class TestToggleResponse:
    """Test cases for ToggleResponse schema."""

    def test_toggle_response_inheritance(self):
        """Test that ToggleResponse inherits from ScheduleResponse."""
        now = datetime.now()
        data = {
            "id": 5,
            "name": "toggle-schedule",
            "cron_expression": "0 13 * * *",
            "agents_yaml": {"toggle_agent": {"role": "toggler"}},
            "tasks_yaml": {"toggle_task": {"description": "toggle task"}},
            "is_active": False,
            "created_at": now,
            "updated_at": now,
        }
        toggle_response = ToggleResponse(**data)

        # Should have all ScheduleResponse attributes
        assert hasattr(toggle_response, "id")
        assert hasattr(toggle_response, "name")
        assert hasattr(toggle_response, "cron_expression")
        assert hasattr(toggle_response, "agents_yaml")
        assert hasattr(toggle_response, "tasks_yaml")
        assert hasattr(toggle_response, "is_active")
        assert hasattr(toggle_response, "created_at")
        assert hasattr(toggle_response, "updated_at")

        # Should behave like ScheduleResponse
        assert toggle_response.id == 5
        assert toggle_response.name == "toggle-schedule"
        assert toggle_response.is_active is False
