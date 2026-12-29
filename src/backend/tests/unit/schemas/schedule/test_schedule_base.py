"""ScheduleBase validation, including flow-execution schedules."""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.schedule import (
    ScheduleBase,
    ScheduleCreate,
    ScheduleResponse,
    ScheduleUpdate,
)
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestScheduleBase:
    """Test cases for ScheduleBase schema."""

    def test_valid_schedule_base_minimal(self):
        """Test ScheduleBase with minimal required fields."""
        data = {
            "name": "test-schedule",
            "cron_expression": "0 9 * * MON-FRI",
            "agents_yaml": {"agent1": {"role": "analyst"}},
            "tasks_yaml": {"task1": {"description": "Analysis task"}},
        }
        schedule = ScheduleBase(**data)
        assert schedule.name == "test-schedule"
        assert schedule.cron_expression == "0 9 * * MON-FRI"
        assert schedule.agents_yaml == {"agent1": {"role": "analyst"}}
        assert schedule.tasks_yaml == {"task1": {"description": "Analysis task"}}
        assert schedule.inputs == {}  # Default
        assert schedule.is_active is True  # Default
        assert schedule.model == DEFAULT_ENGINE_MODEL  # Default

    def test_schedule_schemas_have_no_planning_field(self):
        """Regression: the CrewAI-style planner was removed end to end, so no
        schedule schema carries a ``planning`` field any more.

        ``model`` stays -- it is the model the scheduled RUN uses, not a planner
        model (the old field comment claimed otherwise).
        """
        for schema in (ScheduleBase, ScheduleCreate, ScheduleUpdate, ScheduleResponse):
            assert "planning" not in schema.model_fields, schema.__name__
            assert "model" in schema.model_fields, schema.__name__

        # Legacy payloads still validate; the dropped key is simply ignored.
        schedule = ScheduleBase(
            name="legacy-schedule",
            cron_expression="0 9 * * *",
            agents_yaml={"agent1": {"role": "analyst"}},
            tasks_yaml={"task1": {"description": "Analysis task"}},
            planning=True,
        )
        assert not hasattr(schedule, "planning")
        assert "planning" not in schedule.model_dump()

    def test_valid_schedule_base_full(self):
        """Test ScheduleBase with all fields specified."""
        data = {
            "name": "full-schedule",
            "cron_expression": "0 */6 * * *",
            "agents_yaml": {
                "agent1": {"role": "researcher", "goal": "research topics"},
                "agent2": {"role": "writer", "goal": "write reports"},
            },
            "tasks_yaml": {
                "task1": {"description": "Research task", "agent": "agent1"},
                "task2": {"description": "Writing task", "agent": "agent2"},
            },
            "inputs": {"topic": "AI trends", "format": "report"},
            "is_active": False,
            "model": "gpt-4",
        }
        schedule = ScheduleBase(**data)
        assert schedule.name == "full-schedule"
        assert schedule.cron_expression == "0 */6 * * *"
        assert len(schedule.agents_yaml) == 2
        assert len(schedule.tasks_yaml) == 2
        assert schedule.inputs == {"topic": "AI trends", "format": "report"}
        assert schedule.is_active is False
        assert schedule.model == "gpt-4"

    def test_schedule_base_missing_required_fields(self):
        """Test ScheduleBase validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            ScheduleBase(name="test-schedule")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "cron_expression" in missing_fields

    def test_schedule_base_crew_requires_agents_and_tasks(self):
        """Test ScheduleBase crew execution requires agents_yaml and tasks_yaml."""
        # Default execution_type is 'crew', which requires agents_yaml and tasks_yaml
        data = {
            "name": "empty-schedule",
            "cron_expression": "0 12 * * *",
            "execution_type": "crew",
            # No agents_yaml or tasks_yaml
        }
        with pytest.raises(ValidationError) as exc_info:
            ScheduleBase(**data)
        assert "agents_yaml and tasks_yaml are required for crew executions" in str(
            exc_info.value
        )

    def test_schedule_base_flow_allows_empty_yaml_fields(self):
        """Test ScheduleBase flow execution allows empty YAML dictionaries."""
        data = {
            "name": "flow-schedule",
            "cron_expression": "0 12 * * *",
            "execution_type": "flow",
            "flow_id": uuid4(),
        }
        schedule = ScheduleBase(**data)
        assert schedule.agents_yaml is None
        assert schedule.tasks_yaml is None

    def test_schedule_base_boolean_conversions(self):
        """Test ScheduleBase boolean field conversions."""
        data = {
            "name": "bool-schedule",
            "cron_expression": "0 8 * * *",
            "agents_yaml": {"agent": {"role": "test"}},
            "tasks_yaml": {"task": {"description": "test"}},
            "is_active": "false",
        }
        schedule = ScheduleBase(**data)
        assert schedule.is_active is False


class TestScheduleBaseFlowExecution:
    """Test cases for ScheduleBase flow execution support."""

    def test_schedule_base_default_execution_type(self):
        """Test ScheduleBase default execution type is 'crew'."""
        data = {
            "name": "crew-schedule",
            "cron_expression": "0 9 * * *",
            "agents_yaml": {"agent1": {"role": "analyst"}},
            "tasks_yaml": {"task1": {"description": "analysis"}},
        }
        schedule = ScheduleBase(**data)
        assert schedule.execution_type == "crew"

    def test_schedule_base_flow_execution_type_with_flow_id(self):
        """Test ScheduleBase with flow execution type and flow_id."""
        flow_uuid = uuid4()
        data = {
            "name": "flow-schedule",
            "cron_expression": "0 10 * * *",
            "execution_type": "flow",
            "flow_id": flow_uuid,
        }
        schedule = ScheduleBase(**data)
        assert schedule.execution_type == "flow"
        assert schedule.flow_id == flow_uuid

    def test_schedule_base_flow_execution_type_with_nodes_edges(self):
        """Test ScheduleBase with flow execution type and nodes/edges."""
        nodes = [{"id": "node1", "type": "crew"}]
        edges = [{"source": "node1", "target": "node2"}]
        data = {
            "name": "flow-schedule-nodes",
            "cron_expression": "0 11 * * *",
            "execution_type": "flow",
            "nodes": nodes,
            "edges": edges,
        }
        schedule = ScheduleBase(**data)
        assert schedule.execution_type == "flow"
        assert schedule.nodes == nodes
        assert schedule.edges == edges

    def test_schedule_base_flow_validation_requires_flow_id_or_nodes(self):
        """Test ScheduleBase flow execution requires flow_id or nodes/edges."""
        data = {
            "name": "invalid-flow-schedule",
            "cron_expression": "0 12 * * *",
            "execution_type": "flow",
        }
        with pytest.raises(ValidationError) as exc_info:
            ScheduleBase(**data)
        assert "flow_id or nodes/edges are required for flow executions" in str(
            exc_info.value
        )

    def test_schedule_base_crew_validation_requires_agents_tasks(self):
        """Test ScheduleBase crew execution requires agents_yaml and tasks_yaml."""
        data = {
            "name": "invalid-crew-schedule",
            "cron_expression": "0 13 * * *",
            "execution_type": "crew",
        }
        with pytest.raises(ValidationError) as exc_info:
            ScheduleBase(**data)
        assert "agents_yaml and tasks_yaml are required for crew executions" in str(
            exc_info.value
        )

    def test_schedule_base_flow_config_field(self):
        """Test ScheduleBase with flow_config."""
        flow_config = {"start_method": "kickoff", "checkpoint": True}
        data = {
            "name": "flow-config-schedule",
            "cron_expression": "0 14 * * *",
            "execution_type": "flow",
            "flow_id": uuid4(),
            "flow_config": flow_config,
        }
        schedule = ScheduleBase(**data)
        assert schedule.flow_config == flow_config

    def test_schedule_base_flow_fields_optional_for_crew(self):
        """Test ScheduleBase flow fields are optional for crew execution."""
        data = {
            "name": "crew-no-flow-fields",
            "cron_expression": "0 15 * * *",
            "execution_type": "crew",
            "agents_yaml": {"agent": {"role": "test"}},
            "tasks_yaml": {"task": {"description": "test"}},
        }
        schedule = ScheduleBase(**data)
        assert schedule.flow_id is None
        assert schedule.nodes is None
        assert schedule.edges is None
        assert schedule.flow_config is None
