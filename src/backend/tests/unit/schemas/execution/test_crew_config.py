"""CrewConfig validation, including its flow-execution fields."""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.execution import CrewConfig


class TestCrewConfig:
    """Test cases for CrewConfig schema."""

    def test_valid_crew_config_minimal(self):
        """Test CrewConfig with minimal required fields."""
        config_data = {
            "agents_yaml": {"agent1": {"role": "worker", "goal": "work"}},
            "tasks_yaml": {"task1": {"description": "do work", "agent": "agent1"}},
            "inputs": {"data": "test_data"},
        }
        config = CrewConfig(**config_data)
        assert config.agents_yaml == {"agent1": {"role": "worker", "goal": "work"}}
        assert config.tasks_yaml == {
            "task1": {"description": "do work", "agent": "agent1"}
        }
        assert config.inputs == {"data": "test_data"}
        assert config.reasoning is False  # Default
        assert config.execution_type == "crew"  # Default
        assert config.schema_detection_enabled is True  # Default

    def test_crew_config_has_no_planning_field(self):
        """Regression: the CrewAI-style planner was removed end to end, so
        ``planning`` is no longer a declared CrewConfig field.

        CrewConfig sets ``extra="allow"``, so a legacy client still sending
        ``planning=True`` must not be rejected -- but the value must stay an
        untyped extra and must never reappear as a field with a default that
        the engine could read back and act on.
        """
        assert "planning" not in CrewConfig.model_fields
        assert "planning_llm" not in CrewConfig.model_fields

        config = CrewConfig()
        assert not hasattr(config, "planning")
        assert "planning" not in config.model_dump()

        # Legacy payloads are tolerated, not promoted to fields.
        legacy = CrewConfig(planning=True)
        assert "planning" not in type(legacy).model_fields

    def test_valid_crew_config_full(self):
        """Test CrewConfig with all fields."""
        config_data = {
            "agents_yaml": {
                "analyst": {"role": "Data Analyst", "goal": "Analyze data"}
            },
            "tasks_yaml": {
                "analysis": {"description": "Analyze dataset", "agent": "analyst"}
            },
            "inputs": {"dataset": "sales_data.csv", "period": "Q4"},
            "reasoning": True,
            "model": "databricks-llama-4-maverick",
            "llm_provider": "databricks",
            "execution_type": "crew",
            "schema_detection_enabled": False,
        }
        config = CrewConfig(**config_data)
        assert config.reasoning is True
        assert config.model == "databricks-llama-4-maverick"
        assert config.llm_provider == "databricks"
        assert config.execution_type == "crew"
        assert config.schema_detection_enabled is False

    def test_crew_config_optional_fields_with_defaults(self):
        """Test CrewConfig optional fields use default_factory for empty dicts."""
        # agents_yaml, tasks_yaml, and inputs should default to empty dicts
        config = CrewConfig()

        assert config.agents_yaml == {}
        assert config.tasks_yaml == {}
        assert config.inputs == {}
        assert config.reasoning is False
        assert config.execution_type == "crew"

    def test_crew_config_tasks_property(self):
        """Test CrewConfig tasks property with dict values."""
        # Test with dict values (standard format)
        config_data = {
            "agents_yaml": {"agent1": {"role": "worker"}},
            "tasks_yaml": {"task1": {"description": "work", "agent": "agent1"}},
            "inputs": {},
        }
        config = CrewConfig(**config_data)
        tasks = config.tasks
        assert tasks == {"task1": {"description": "work", "agent": "agent1"}}

        # Test with nested dict structure
        config_data["tasks_yaml"] = {
            "task1": {"description": "work", "agent": "agent1", "tools": ["tool1"]}
        }
        config = CrewConfig(**config_data)
        tasks = config.tasks
        assert tasks == {
            "task1": {"description": "work", "agent": "agent1", "tools": ["tool1"]}
        }

    def test_crew_config_agents_property(self):
        """Test CrewConfig agents property with dict values."""
        # Test with dict values (standard format)
        config_data = {
            "agents_yaml": {"agent1": {"role": "worker", "goal": "work"}},
            "tasks_yaml": {"task1": {"description": "work"}},
            "inputs": {},
        }
        config = CrewConfig(**config_data)
        agents = config.agents
        assert agents == {"agent1": {"role": "worker", "goal": "work"}}

        # Test with complex agent structure
        config_data["agents_yaml"] = {
            "agent1": {
                "role": "worker",
                "goal": "work",
                "tools": ["tool1"],
                "memory": True,
            }
        }
        config = CrewConfig(**config_data)
        agents = config.agents
        assert agents == {
            "agent1": {
                "role": "worker",
                "goal": "work",
                "tools": ["tool1"],
                "memory": True,
            }
        }

    def test_crew_config_validation_errors(self):
        """Test CrewConfig validation errors for invalid input types."""
        # Test invalid agents_yaml type
        with pytest.raises(ValidationError) as exc_info:
            CrewConfig(
                agents_yaml="not a dict",
                tasks_yaml={"task1": {"description": "work"}},
                inputs={},
            )

        errors = exc_info.value.errors()
        assert any(error["type"] == "dict_type" for error in errors)

        # Test invalid tasks_yaml type
        with pytest.raises(ValidationError) as exc_info:
            CrewConfig(
                agents_yaml={"agent1": {"role": "worker"}},
                tasks_yaml="not a dict",
                inputs={},
            )

        errors = exc_info.value.errors()
        assert any(error["type"] == "dict_type" for error in errors)

        # Test invalid nested structure in agents_yaml
        with pytest.raises(ValidationError) as exc_info:
            CrewConfig(
                agents_yaml={"agent1": "should be dict"},
                tasks_yaml={"task1": {"description": "work"}},
                inputs={},
            )

        errors = exc_info.value.errors()
        assert any(error["type"] == "dict_type" for error in errors)

    def test_crew_config_property_error_handling(self):
        """Test CrewConfig property error handling by bypassing validation."""
        # Create a valid config first
        config_data = {
            "agents_yaml": {"agent1": {"role": "worker"}},
            "tasks_yaml": {"task1": {"description": "work"}},
            "inputs": {},
        }
        config = CrewConfig(**config_data)

        # Test agents property with non-dict tasks_yaml by directly setting attribute
        config.tasks_yaml = "not a dict"
        with pytest.raises(
            ValueError, match="Tasks configuration must be a dictionary"
        ):
            _ = config.tasks

        # Test agents property with non-dict agents_yaml by directly setting attribute
        config.agents_yaml = "not a dict"
        with pytest.raises(
            ValueError, match="Agents configuration must be a dictionary"
        ):
            _ = config.agents

        # Test JSON parsing error in tasks property
        config.tasks_yaml = {"task1": "invalid json {"}
        with pytest.raises(
            ValueError, match="Task configuration for task1 is not a valid JSON string"
        ):
            _ = config.tasks

        # Test JSON parsing error in agents property
        config.agents_yaml = {"agent1": "invalid json {"}
        with pytest.raises(
            ValueError,
            match="Agent configuration for agent1 is not a valid JSON string",
        ):
            _ = config.agents

        # Test valid JSON string parsing in tasks
        config.tasks_yaml = {"task1": '{"description": "work", "agent": "agent1"}'}
        tasks = config.tasks
        assert tasks == {"task1": {"description": "work", "agent": "agent1"}}

        # Test valid JSON string parsing in agents
        config.agents_yaml = {"agent1": '{"role": "worker", "goal": "work"}'}
        agents = config.agents
        assert agents == {"agent1": {"role": "worker", "goal": "work"}}

    def test_crew_config_llm_providers(self):
        """Test CrewConfig with various LLM providers."""
        providers = [
            "openai",
            "anthropic",
            "databricks",
            "azure_openai",
            "google",
            "local",
        ]

        for provider in providers:
            config_data = {
                "agents_yaml": {"agent1": {"role": "worker"}},
                "tasks_yaml": {"task1": {"description": "work"}},
                "inputs": {},
                "llm_provider": provider,
            }
            config = CrewConfig(**config_data)
            assert config.llm_provider == provider


class TestCrewConfigFlowFields:
    """Test cases for CrewConfig flow execution fields."""

    def test_crew_config_flow_execution_type(self):
        """Test CrewConfig with flow execution type."""
        flow_id = str(uuid4())
        config = CrewConfig(
            execution_type="flow",
            flow_id=flow_id,
            nodes=[{"id": "node1", "type": "crew"}],
            edges=[{"source": "node1", "target": "node2"}],
        )

        assert config.execution_type == "flow"
        assert config.flow_id == flow_id
        assert len(config.nodes) == 1
        assert len(config.edges) == 1

    def test_crew_config_with_all_flow_fields(self):
        """Test CrewConfig with all flow-related fields."""
        flow_id = str(uuid4())
        nodes = [
            {"id": "crew1", "type": "crew", "data": {"name": "Research Crew"}},
            {"id": "crew2", "type": "crew", "data": {"name": "Analysis Crew"}},
            {"id": "router", "type": "router", "data": {"conditions": []}},
        ]
        edges = [
            {"id": "e1", "source": "crew1", "target": "router"},
            {"id": "e2", "source": "router", "target": "crew2"},
        ]
        flow_config = {
            "start_method": "kickoff",
            "max_concurrency": 5,
            "checkpoint_enabled": True,
            "error_handling": "retry",
        }

        config = CrewConfig(
            execution_type="flow",
            flow_id=flow_id,
            nodes=nodes,
            edges=edges,
            flow_config=flow_config,
            inputs={"topic": "AI research"},
            model="gpt-4",
        )

        assert config.execution_type == "flow"
        assert config.flow_id == flow_id
        assert len(config.nodes) == 3
        assert len(config.edges) == 2
        assert config.flow_config["checkpoint_enabled"] is True
        assert config.inputs["topic"] == "AI research"
        assert config.model == "gpt-4"

    def test_crew_config_flow_fields_nullable_for_crew(self):
        """Test CrewConfig flow fields are nullable for crew execution."""
        config = CrewConfig(
            execution_type="crew",
            agents_yaml={"agent": {"role": "test"}},
            tasks_yaml={"task": {"description": "test"}},
            inputs={},
        )

        assert config.flow_id is None
        assert config.nodes is None
        assert config.edges is None
        assert config.flow_config is None

    def test_crew_config_flow_id_accepts_string(self):
        """Test CrewConfig accepts string for flow_id (UUID as string)."""
        flow_id = str(uuid4())
        config = CrewConfig(execution_type="flow", flow_id=flow_id, nodes=[], edges=[])

        assert config.flow_id == flow_id
        assert isinstance(config.flow_id, str)

    def test_crew_config_flow_without_agents_tasks(self):
        """Test CrewConfig for flow execution without agents/tasks (uses defaults)."""
        config = CrewConfig(
            execution_type="flow", flow_id=str(uuid4()), nodes=[{"id": "n1"}], edges=[]
        )

        # Should use default_factory=dict for agents_yaml and tasks_yaml
        assert config.agents_yaml == {}
        assert config.tasks_yaml == {}

    def test_crew_config_flow_with_complex_nodes(self):
        """Test CrewConfig with complex flow nodes structure."""
        nodes = [
            {"id": "start", "type": "start", "position": {"x": 0, "y": 0}, "data": {}},
            {
                "id": "crew_research",
                "type": "crew",
                "position": {"x": 200, "y": 0},
                "data": {
                    "name": "Research Crew",
                    "agents_yaml": {"researcher": {"role": "Researcher"}},
                    "tasks_yaml": {"research": {"description": "Research topic"}},
                },
            },
            {
                "id": "router_decision",
                "type": "router",
                "position": {"x": 400, "y": 0},
                "data": {
                    "conditions": [
                        {"key": "result", "operator": "contains", "value": "success"}
                    ]
                },
            },
            {"id": "end", "type": "end", "position": {"x": 600, "y": 0}, "data": {}},
        ]
        edges = [
            {
                "id": "e1",
                "source": "start",
                "target": "crew_research",
                "sourceHandle": "output",
            },
            {
                "id": "e2",
                "source": "crew_research",
                "target": "router_decision",
                "sourceHandle": "output",
            },
            {
                "id": "e3",
                "source": "router_decision",
                "target": "end",
                "sourceHandle": "true",
            },
        ]

        config = CrewConfig(execution_type="flow", nodes=nodes, edges=edges)

        assert len(config.nodes) == 4
        assert len(config.edges) == 3
        assert config.nodes[1]["data"]["name"] == "Research Crew"
        assert config.edges[0]["sourceHandle"] == "output"

    def test_crew_config_flow_config_structure(self):
        """Test CrewConfig with various flow_config structures."""
        flow_configs = [
            {"start_method": "kickoff"},
            {"checkpoint_enabled": True, "max_concurrency": 10},
            {"error_handling": "retry", "retry_count": 3},
            {"parallel_execution": True, "timeout": 3600},
            {},  # Empty config
        ]

        for fc in flow_configs:
            config = CrewConfig(
                execution_type="flow", flow_id=str(uuid4()), flow_config=fc
            )
            assert config.flow_config == fc

    def test_crew_config_resume_parameters(self):
        """Test CrewConfig with checkpoint resume parameters."""
        config = CrewConfig(
            execution_type="flow",
            flow_id=str(uuid4()),
            nodes=[{"id": "n1"}],
            edges=[],
            resume_from_flow_uuid="state-uuid-12345",
            resume_from_execution_id=123,
            resume_from_crew_sequence=2,
        )

        assert config.resume_from_flow_uuid == "state-uuid-12345"
        assert config.resume_from_execution_id == 123
        assert config.resume_from_crew_sequence == 2

    def test_crew_config_model_config_extra_allow(self):
        """Test CrewConfig allows extra fields."""
        config = CrewConfig(
            execution_type="crew",
            agents_yaml={},
            tasks_yaml={},
            custom_field="custom_value",
        )

        # The model_config has extra="allow", so this should work
        assert hasattr(config, "custom_field")
        assert config.custom_field == "custom_value"
