"""The schedule CrewConfig, including flow-execution support."""

from uuid import UUID, uuid4

from src.schemas.schedule import CrewConfig
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestCrewConfig:
    """Test cases for CrewConfig schema."""

    def test_valid_crew_config_minimal(self):
        """Test CrewConfig with minimal required fields."""
        data = {
            "agents_yaml": {"agent": {"role": "worker"}},
            "tasks_yaml": {"task": {"description": "work task"}},
        }
        config = CrewConfig(**data)
        assert config.agents_yaml == {"agent": {"role": "worker"}}
        assert config.tasks_yaml == {"task": {"description": "work task"}}
        assert config.inputs == {}  # Default
        assert config.model == DEFAULT_ENGINE_MODEL  # Default

    def test_crew_config_has_no_planning_field(self):
        """Regression: the schedule CrewConfig no longer carries ``planning``.

        A legacy scheduled-job payload still validates -- the key is dropped
        rather than rejected -- but it must never reappear as a field.
        """
        assert "planning" not in CrewConfig.model_fields

        config = CrewConfig(
            agents_yaml={"agent": {"role": "worker"}},
            tasks_yaml={"task": {"description": "work task"}},
            planning=True,
        )
        assert not hasattr(config, "planning")
        assert "planning" not in config.model_dump()

    def test_valid_crew_config_full(self):
        """Test CrewConfig with all fields specified."""
        data = {
            "agents_yaml": {
                "analyst": {"role": "data_analyst", "goal": "analyze data"},
                "reporter": {"role": "report_writer", "goal": "write reports"},
            },
            "tasks_yaml": {
                "analysis": {"description": "analyze the data", "agent": "analyst"},
                "reporting": {"description": "write the report", "agent": "reporter"},
            },
            "inputs": {"dataset": "sales_data.csv", "period": "Q4"},
            "model": "gpt-4",
        }
        config = CrewConfig(**data)
        assert len(config.agents_yaml) == 2
        assert len(config.tasks_yaml) == 2
        assert config.inputs == {"dataset": "sales_data.csv", "period": "Q4"}
        assert config.model == "gpt-4"

    def test_crew_config_optional_fields_with_defaults(self):
        """Test CrewConfig optional fields use default_factory for empty dicts."""
        # agents_yaml, tasks_yaml all default to empty dicts
        config = CrewConfig()

        assert config.agents_yaml == {}
        assert config.tasks_yaml == {}
        assert config.inputs == {}

    def test_crew_config_empty_yaml_fields(self):
        """Test CrewConfig with empty YAML dictionaries."""
        data = {"agents_yaml": {}, "tasks_yaml": {}}
        config = CrewConfig(**data)
        assert config.agents_yaml == {}
        assert config.tasks_yaml == {}

    def test_crew_config_boolean_and_string_defaults(self):
        """Test CrewConfig default values for string and dict fields."""
        data = {
            "agents_yaml": {"agent": {"role": "default_test"}},
            "tasks_yaml": {"task": {"description": "default test task"}},
        }
        config = CrewConfig(**data)
        assert config.model == DEFAULT_ENGINE_MODEL
        assert isinstance(config.inputs, dict)
        assert len(config.inputs) == 0


class TestCrewConfigFlowSupport:
    """Test cases for CrewConfig flow execution support."""

    def test_crew_config_default_execution_type(self):
        """Test CrewConfig default execution type is 'crew'."""
        config = CrewConfig(
            agents_yaml={"agent": {"role": "test"}},
            tasks_yaml={"task": {"description": "test"}},
        )
        assert config.execution_type == "crew"

    def test_crew_config_flow_execution_type(self):
        """Test CrewConfig with flow execution type."""
        flow_uuid = uuid4()
        config = CrewConfig(
            execution_type="flow", flow_id=flow_uuid, nodes=[{"id": "node1"}], edges=[]
        )
        assert config.execution_type == "flow"
        assert config.flow_id == flow_uuid

    def test_crew_config_with_flow_fields(self):
        """Test CrewConfig with all flow fields."""
        flow_uuid = uuid4()
        nodes = [
            {"id": "crew1", "type": "crew", "data": {"name": "Research"}},
            {"id": "crew2", "type": "crew", "data": {"name": "Analysis"}},
        ]
        edges = [{"id": "e1", "source": "crew1", "target": "crew2"}]
        flow_config = {"checkpoint_enabled": True, "max_concurrency": 3}

        config = CrewConfig(
            execution_type="flow",
            flow_id=flow_uuid,
            nodes=nodes,
            edges=edges,
            flow_config=flow_config,
        )

        assert config.execution_type == "flow"
        assert config.flow_id == flow_uuid
        assert len(config.nodes) == 2
        assert len(config.edges) == 1
        assert config.flow_config["checkpoint_enabled"] is True

    def test_crew_config_optional_fields_with_defaults(self):
        """Test CrewConfig optional fields use default_factory."""
        # Test that agents_yaml, tasks_yaml, inputs default to empty dicts
        config = CrewConfig(execution_type="flow", nodes=[{"id": "n1"}], edges=[])

        assert config.agents_yaml == {}
        assert config.tasks_yaml == {}
        assert config.inputs == {}

    def test_crew_config_flow_fields_nullable(self):
        """Test CrewConfig flow fields are nullable for crew execution."""
        config = CrewConfig(
            execution_type="crew",
            agents_yaml={"agent": {"role": "test"}},
            tasks_yaml={"task": {"description": "test"}},
        )

        assert config.flow_id is None
        assert config.nodes is None
        assert config.edges is None
        assert config.flow_config is None

    def test_crew_config_with_inputs_for_flow(self):
        """Test CrewConfig carries inputs + model for flow execution.

        Formerly ``test_crew_config_with_inputs_and_planning``; the planner was
        removed, so this also guards that ``planning`` is not resurrected on the
        flow-scheduling path.
        """
        config = CrewConfig(
            execution_type="flow",
            flow_id=uuid4(),
            inputs={"topic": "AI", "depth": "detailed"},
            model="gpt-4",
        )

        assert config.inputs["topic"] == "AI"
        assert config.model == "gpt-4"
        assert not hasattr(config, "planning")

    def test_crew_config_uuid_flow_id(self):
        """Test CrewConfig accepts UUID for flow_id."""
        flow_uuid = uuid4()
        config = CrewConfig(
            execution_type="flow", flow_id=flow_uuid, nodes=[], edges=[]
        )

        assert config.flow_id == flow_uuid
        assert isinstance(config.flow_id, UUID)
