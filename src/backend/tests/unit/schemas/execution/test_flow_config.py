"""FlowConfig validation."""

import pytest
from pydantic import ValidationError

from src.schemas.execution import FlowConfig


class TestFlowConfig:
    """Test cases for FlowConfig schema."""

    def test_valid_flow_config_minimal(self):
        """Test FlowConfig with minimal required fields."""
        config_data = {"name": "Test Flow"}
        config = FlowConfig(**config_data)
        assert config.name == "Test Flow"
        assert config.listeners == []  # Default
        assert config.actions == []  # Default
        assert config.startingPoints == []  # Default
        assert config.execution_type == "flow"  # Default
        assert config.tools == []  # Default
        assert config.max_rpm == 10  # Default
        assert config.reasoning is False  # Default

    def test_flow_config_has_no_planning_fields(self):
        """Regression: the CrewAI-style planner was removed end to end, so
        ``planning``/``planning_llm`` are neither FlowConfig fields nor keys of
        the normalized dict the flow engine consumes.

        A legacy payload carrying them must still validate (they are simply
        dropped) so old saved flows keep loading.
        """
        assert "planning" not in FlowConfig.model_fields
        assert "planning_llm" not in FlowConfig.model_fields

        config = FlowConfig(name="Legacy Flow", planning=True, planning_llm="gpt-4")
        assert not hasattr(config, "planning")
        assert not hasattr(config, "planning_llm")

        normalized = config.normalize()
        assert "planning" not in normalized
        assert "planning_llm" not in normalized
        # The reasoning budget replaced the planner and is still normalized.
        assert normalized["reasoning"] is False
        assert normalized["reasoning_llm"] is None

    def test_valid_flow_config_full(self):
        """Test FlowConfig with all fields."""
        config_data = {
            "id": "flow_123",
            "name": "Complex Data Pipeline",
            "listeners": [{"event": "start", "action": "initialize"}],
            "actions": [
                {"type": "data_load", "config": {"source": "database"}},
                {"type": "transform", "config": {"method": "normalize"}},
            ],
            "startingPoints": [{"node": "data_loader", "inputs": ["raw_data"]}],
            "type": "sequential",
            "crewName": "Data Processing Crew",
            "crewRef": "crew_456",
            "model": "databricks-llama-4-maverick",
            "llm_provider": "databricks",
            "tools": [
                {"name": "sql_tool", "type": "database"},
                {"name": "pandas_tool", "type": "processing"},
            ],
            "max_rpm": 50,
            "output_dir": "/outputs/flow_123",
            "reasoning": True,
            "reasoning_llm": "claude-3-sonnet",
        }
        config = FlowConfig(**config_data)

        assert config.id == "flow_123"
        assert config.name == "Complex Data Pipeline"
        assert len(config.listeners) == 1
        assert len(config.actions) == 2
        assert len(config.startingPoints) == 1
        assert config.type == "sequential"
        assert config.crewName == "Data Processing Crew"
        assert config.crewRef == "crew_456"
        assert config.model == "databricks-llama-4-maverick"
        assert config.llm_provider == "databricks"
        assert len(config.tools) == 2
        assert config.max_rpm == 50
        assert config.output_dir == "/outputs/flow_123"
        assert config.reasoning is True
        assert config.reasoning_llm == "claude-3-sonnet"

    def test_flow_config_missing_name(self):
        """Test FlowConfig validation with missing name."""
        with pytest.raises(ValidationError) as exc_info:
            FlowConfig()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "name" in missing_fields

    def test_flow_config_normalize_method(self):
        """Test FlowConfig normalize method."""
        config_data = {
            "name": "Normalize Test Flow",
            "listeners": [{"event": "test"}],
            "actions": [{"type": "test_action"}],
            "model": "test_model",
        }
        config = FlowConfig(**config_data)
        normalized = config.normalize()

        # Check that normalize returns a dictionary
        assert isinstance(normalized, dict)

        # Check that all expected keys are present
        expected_keys = {
            "id",
            "name",
            "listeners",
            "actions",
            "startingPoints",
            "type",
            "crewName",
            "crewRef",
            "model",
            "llm_provider",
            "tools",
            "max_rpm",
            "output_dir",
            "reasoning",
            "reasoning_llm",
        }
        assert set(normalized.keys()) == expected_keys

        # Check specific values
        assert normalized["name"] == "Normalize Test Flow"
        assert normalized["listeners"] == [{"event": "test"}]
        assert normalized["actions"] == [{"type": "test_action"}]
        assert normalized["model"] == "test_model"
        assert normalized["max_rpm"] == 10  # Default value

        # Check that ID is generated if not provided
        assert normalized["id"] is not None
        assert normalized["id"].startswith("flow-")

    def test_flow_config_normalize_with_id(self):
        """Test FlowConfig normalize method with provided ID."""
        config_data = {"id": "custom_flow_id", "name": "Custom ID Flow"}
        config = FlowConfig(**config_data)
        normalized = config.normalize()

        # Check that provided ID is preserved
        assert normalized["id"] == "custom_flow_id"

    def test_flow_config_execution_type_validation(self):
        """Test FlowConfig execution_type field."""
        config_data = {"name": "Test Flow", "execution_type": "custom_flow"}
        config = FlowConfig(**config_data)
        assert config.execution_type == "custom_flow"

        # Test default value
        config_data = {"name": "Default Flow"}
        config = FlowConfig(**config_data)
        assert config.execution_type == "flow"
