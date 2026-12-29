"""ScheduleCreate, ScheduleCreateFromExecution and ScheduleUpdate, crews and flows."""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.schedule import (
    ScheduleCreate,
    ScheduleCreateFromExecution,
    ScheduleUpdate,
)


class TestScheduleCreate:
    """Test cases for ScheduleCreate schema."""

    def test_schedule_create_inheritance(self):
        """Test that ScheduleCreate inherits from ScheduleBase."""
        data = {
            "name": "create-schedule",
            "cron_expression": "0 10 * * *",
            "agents_yaml": {"agent": {"role": "creator"}},
            "tasks_yaml": {"task": {"description": "creation task"}},
        }
        create_schedule = ScheduleCreate(**data)

        # Should have all base class attributes
        assert hasattr(create_schedule, "name")
        assert hasattr(create_schedule, "cron_expression")
        assert hasattr(create_schedule, "agents_yaml")
        assert hasattr(create_schedule, "tasks_yaml")
        assert hasattr(create_schedule, "inputs")
        assert hasattr(create_schedule, "is_active")
        assert hasattr(create_schedule, "model")
        # The planner was removed, so the inherited surface must NOT include it.
        assert not hasattr(create_schedule, "planning")

        # Should behave like base class
        assert create_schedule.name == "create-schedule"
        assert create_schedule.cron_expression == "0 10 * * *"
        assert create_schedule.is_active is True  # Default

    def test_schedule_create_with_custom_values(self):
        """Test ScheduleCreate with custom values."""
        data = {
            "name": "custom-create-schedule",
            "cron_expression": "30 14 * * FRI",
            "agents_yaml": {"custom_agent": {"role": "custom"}},
            "tasks_yaml": {"custom_task": {"description": "custom task"}},
            "inputs": {"custom_input": "value"},
            "model": "claude-3",
        }
        create_schedule = ScheduleCreate(**data)
        assert create_schedule.name == "custom-create-schedule"
        assert create_schedule.inputs == {"custom_input": "value"}
        assert create_schedule.model == "claude-3"


class TestScheduleCreateFromExecution:
    """Test cases for ScheduleCreateFromExecution schema."""

    def test_valid_schedule_create_from_execution(self):
        """Test ScheduleCreateFromExecution with all fields."""
        data = {
            "name": "execution-schedule",
            "cron_expression": "0 16 * * *",
            "execution_id": 123,
            "is_active": False,
        }
        schedule = ScheduleCreateFromExecution(**data)
        assert schedule.name == "execution-schedule"
        assert schedule.cron_expression == "0 16 * * *"
        assert schedule.execution_id == 123
        assert schedule.is_active is False

    def test_schedule_create_from_execution_defaults(self):
        """Test ScheduleCreateFromExecution with default values."""
        data = {
            "name": "default-execution-schedule",
            "cron_expression": "0 18 * * *",
            "execution_id": 456,
        }
        schedule = ScheduleCreateFromExecution(**data)
        assert schedule.name == "default-execution-schedule"
        assert schedule.execution_id == 456
        assert schedule.is_active is True  # Default

    def test_schedule_create_from_execution_missing_fields(self):
        """Test ScheduleCreateFromExecution validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            ScheduleCreateFromExecution(
                name="incomplete-schedule", cron_expression="0 20 * * *"
            )

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "execution_id" in missing_fields

    def test_execution_id_keeps_its_type(self):
        """execution_id is an int row id OR a string job id (chat anchors runs
        by UUID); neither is coerced into the other."""
        base = {"name": "type-test-schedule", "cron_expression": "0 22 * * *"}
        assert ScheduleCreateFromExecution(**base, execution_id=123).execution_id == 123
        as_text = ScheduleCreateFromExecution(**base, execution_id="123")
        assert as_text.execution_id == "123"
        job = ScheduleCreateFromExecution(
            **base, execution_id="5389f0aa-9e43-4ad6-aab0-55ba944bad5b"
        )
        assert job.execution_id == "5389f0aa-9e43-4ad6-aab0-55ba944bad5b"


class TestScheduleUpdate:
    """Test cases for ScheduleUpdate schema."""

    def test_schedule_update_inheritance(self):
        """Test that ScheduleUpdate inherits from ScheduleBase."""
        data = {
            "name": "update-schedule",
            "cron_expression": "0 11 * * *",
            "agents_yaml": {"updated_agent": {"role": "updater"}},
            "tasks_yaml": {"updated_task": {"description": "update task"}},
        }
        update_schedule = ScheduleUpdate(**data)

        # Should have all base class attributes
        assert hasattr(update_schedule, "name")
        assert hasattr(update_schedule, "cron_expression")
        assert hasattr(update_schedule, "agents_yaml")
        assert hasattr(update_schedule, "tasks_yaml")
        assert hasattr(update_schedule, "inputs")
        assert hasattr(update_schedule, "is_active")
        assert hasattr(update_schedule, "model")
        # The planner was removed, so the inherited surface must NOT include it.
        assert not hasattr(update_schedule, "planning")

        # Should behave like base class
        assert update_schedule.name == "update-schedule"
        assert update_schedule.cron_expression == "0 11 * * *"

    def test_schedule_update_partial_fields(self):
        """Test ScheduleUpdate with partial field updates."""
        data = {
            "name": "partial-update-schedule",
            "is_active": False,
            "model": "gpt-3.5-turbo",
        }
        # Note: ScheduleUpdate inherits from ScheduleBase, so required fields are still required
        # This test would need to include all required fields from ScheduleBase
        with pytest.raises(ValidationError):
            ScheduleUpdate(**data)


class TestScheduleCreateFlowExecution:
    """Test cases for ScheduleCreate with flow execution."""

    def test_schedule_create_flow_with_flow_id(self):
        """Test ScheduleCreate for flow execution with flow_id."""
        flow_uuid = uuid4()
        data = {
            "name": "new-flow-schedule",
            "cron_expression": "0 9 * * *",
            "execution_type": "flow",
            "flow_id": flow_uuid,
        }
        schedule = ScheduleCreate(**data)

        assert schedule.execution_type == "flow"
        assert schedule.flow_id == flow_uuid

    def test_schedule_create_flow_with_nodes_edges(self):
        """Test ScheduleCreate for flow execution with nodes/edges."""
        data = {
            "name": "new-flow-schedule",
            "cron_expression": "0 10 * * *",
            "execution_type": "flow",
            "nodes": [{"id": "node1"}],
            "edges": [{"source": "node1", "target": "node2"}],
        }
        schedule = ScheduleCreate(**data)

        assert schedule.execution_type == "flow"
        assert len(schedule.nodes) == 1
        assert len(schedule.edges) == 1


class TestScheduleUpdateFlowExecution:
    """Test cases for ScheduleUpdate with flow execution."""

    def test_schedule_update_change_to_flow(self):
        """Test ScheduleUpdate changing execution type to flow."""
        data = {
            "name": "updated-flow-schedule",
            "cron_expression": "0 9 * * *",
            "execution_type": "flow",
            "flow_id": uuid4(),
        }
        schedule = ScheduleUpdate(**data)

        assert schedule.execution_type == "flow"
        assert schedule.flow_id is not None

    def test_schedule_update_flow_nodes_edges(self):
        """Test ScheduleUpdate updating flow nodes and edges."""
        new_nodes = [{"id": "new_node"}]
        new_edges = [{"source": "new_node", "target": "other"}]
        data = {
            "name": "updated-flow",
            "cron_expression": "0 10 * * *",
            "execution_type": "flow",
            "nodes": new_nodes,
            "edges": new_edges,
        }
        schedule = ScheduleUpdate(**data)

        assert schedule.nodes == new_nodes
        assert schedule.edges == new_edges
