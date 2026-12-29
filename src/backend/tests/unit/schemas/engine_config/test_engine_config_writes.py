"""EngineConfig create, update, toggle, value and Kasal flow-config updates."""

import pytest
from pydantic import ValidationError

from src.schemas.engine_config import (
    EngineConfigCreate,
    EngineConfigToggleUpdate,
    EngineConfigUpdate,
    EngineConfigValueUpdate,
    KasalFlowConfigUpdate,
)


class TestEngineConfigCreate:
    """Test cases for EngineConfigCreate schema."""

    def test_engine_config_create_inheritance(self):
        """Test that EngineConfigCreate inherits from EngineConfigBase."""
        create_data = {
            "engine_name": "new_engine",
            "engine_type": "new_type",
            "config_key": "new_config",
            "config_value": "new_value",
            "description": "New engine configuration",
        }
        create_config = EngineConfigCreate(**create_data)

        # Should have all base class attributes
        assert hasattr(create_config, "engine_name")
        assert hasattr(create_config, "engine_type")
        assert hasattr(create_config, "config_key")
        assert hasattr(create_config, "config_value")
        assert hasattr(create_config, "enabled")
        assert hasattr(create_config, "description")

        # Should behave like base class
        assert create_config.engine_name == "new_engine"
        assert create_config.engine_type == "new_type"
        assert create_config.config_key == "new_config"
        assert create_config.config_value == "new_value"
        assert create_config.enabled is True  # Default
        assert create_config.description == "New engine configuration"

    def test_engine_config_create_common_scenarios(self):
        """Test EngineConfigCreate with common configuration scenarios."""
        scenarios = [
            {
                "name": "crewai_flow_enable",
                "data": {
                    "engine_name": "kasal",
                    "engine_type": "workflow",
                    "config_key": "flow_enabled",
                    "config_value": "true",
                    "description": "Enable CrewAI flow functionality",
                },
            },
            {
                "name": "model_configuration",
                "data": {
                    "engine_name": "databricks",
                    "engine_type": "ai",
                    "config_key": "default_model",
                    "config_value": "databricks-llama-4-maverick",
                    "enabled": True,
                    "description": "Default AI model for Databricks",
                },
            },
            {
                "name": "processing_limits",
                "data": {
                    "engine_name": "data_processor",
                    "engine_type": "processing",
                    "config_key": "max_concurrent_jobs",
                    "config_value": "5",
                    "enabled": False,
                    "description": "Maximum concurrent processing jobs",
                },
            },
        ]

        for scenario in scenarios:
            create_config = EngineConfigCreate(**scenario["data"])
            assert create_config.engine_name == scenario["data"]["engine_name"]
            assert create_config.config_key == scenario["data"]["config_key"]


class TestEngineConfigUpdate:
    """Test cases for EngineConfigUpdate schema."""

    def test_engine_config_update_all_optional(self):
        """Test that all EngineConfigUpdate fields are optional."""
        update = EngineConfigUpdate()
        assert update.engine_type is None
        assert update.config_key is None
        assert update.config_value is None
        assert update.enabled is None
        assert update.description is None

    def test_engine_config_update_partial(self):
        """Test EngineConfigUpdate with partial fields."""
        update_data = {"config_value": "updated_value", "enabled": False}
        update = EngineConfigUpdate(**update_data)
        assert update.config_value == "updated_value"
        assert update.enabled is False
        assert update.engine_type is None
        assert update.config_key is None
        assert update.description is None

    def test_engine_config_update_full(self):
        """Test EngineConfigUpdate with all fields."""
        update_data = {
            "engine_type": "updated_ai",
            "config_key": "updated_model",
            "config_value": "new_model_endpoint",
            "enabled": True,
            "description": "Updated model configuration",
        }
        update = EngineConfigUpdate(**update_data)
        assert update.engine_type == "updated_ai"
        assert update.config_key == "updated_model"
        assert update.config_value == "new_model_endpoint"
        assert update.enabled is True
        assert update.description == "Updated model configuration"

    def test_engine_config_update_scenarios(self):
        """Test EngineConfigUpdate with different update scenarios."""
        scenarios = [
            {
                "name": "enable_only",
                "data": {"enabled": True},
                "description": "Enable a disabled configuration",
            },
            {
                "name": "value_only",
                "data": {"config_value": "new_endpoint_url"},
                "description": "Update configuration value only",
            },
            {
                "name": "description_only",
                "data": {"description": "Updated description"},
                "description": "Update description only",
            },
            {
                "name": "type_and_key",
                "data": {"engine_type": "ai_v2", "config_key": "model_v2"},
                "description": "Update type and key together",
            },
        ]

        for scenario in scenarios:
            update = EngineConfigUpdate(**scenario["data"])
            for key, value in scenario["data"].items():
                assert getattr(update, key) == value


class TestEngineConfigToggleUpdate:
    """Test cases for EngineConfigToggleUpdate schema."""

    def test_valid_engine_config_toggle_update(self):
        """Test EngineConfigToggleUpdate with valid data."""
        toggle_data = {"enabled": True}
        toggle = EngineConfigToggleUpdate(**toggle_data)
        assert toggle.enabled is True

        toggle_data = {"enabled": False}
        toggle = EngineConfigToggleUpdate(**toggle_data)
        assert toggle.enabled is False

    def test_engine_config_toggle_update_missing_field(self):
        """Test EngineConfigToggleUpdate validation with missing enabled field."""
        with pytest.raises(ValidationError) as exc_info:
            EngineConfigToggleUpdate()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "enabled" in missing_fields

    def test_engine_config_toggle_update_boolean_conversion(self):
        """Test EngineConfigToggleUpdate boolean field conversion."""
        toggle_data = {"enabled": "true"}
        toggle = EngineConfigToggleUpdate(**toggle_data)
        assert toggle.enabled is True

        toggle_data = {"enabled": 0}
        toggle = EngineConfigToggleUpdate(**toggle_data)
        assert toggle.enabled is False

        toggle_data = {"enabled": 1}
        toggle = EngineConfigToggleUpdate(**toggle_data)
        assert toggle.enabled is True


class TestEngineConfigValueUpdate:
    """Test cases for EngineConfigValueUpdate schema."""

    def test_valid_engine_config_value_update(self):
        """Test EngineConfigValueUpdate with valid data."""
        value_data = {"config_value": "new_configuration_value"}
        value_update = EngineConfigValueUpdate(**value_data)
        assert value_update.config_value == "new_configuration_value"

    def test_engine_config_value_update_missing_field(self):
        """Test EngineConfigValueUpdate validation with missing config_value field."""
        with pytest.raises(ValidationError) as exc_info:
            EngineConfigValueUpdate()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "config_value" in missing_fields

    def test_engine_config_value_update_empty_string(self):
        """Test EngineConfigValueUpdate with empty string."""
        value_data = {"config_value": ""}
        value_update = EngineConfigValueUpdate(**value_data)
        assert value_update.config_value == ""

    def test_engine_config_value_update_json_values(self):
        """Test EngineConfigValueUpdate with JSON string values."""
        json_values = [
            '{"temperature": 0.8, "max_tokens": 500}',
            '["feature_a", "feature_b", "feature_c"]',
            '{"nested": {"key": "value", "number": 42}}',
            "simple_string_value",
            "12345",
            "true",
        ]

        for json_value in json_values:
            value_data = {"config_value": json_value}
            value_update = EngineConfigValueUpdate(**value_data)
            assert value_update.config_value == json_value


class TestKasalFlowConfigUpdate:
    """Test cases for KasalFlowConfigUpdate schema."""

    def test_valid_crewai_flow_config_update(self):
        """Test KasalFlowConfigUpdate with valid data."""
        flow_data = {"flow_enabled": True}
        flow_update = KasalFlowConfigUpdate(**flow_data)
        assert flow_update.flow_enabled is True

        flow_data = {"flow_enabled": False}
        flow_update = KasalFlowConfigUpdate(**flow_data)
        assert flow_update.flow_enabled is False

    def test_crewai_flow_config_update_missing_field(self):
        """Test KasalFlowConfigUpdate validation with missing flow_enabled field."""
        with pytest.raises(ValidationError) as exc_info:
            KasalFlowConfigUpdate()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "flow_enabled" in missing_fields

    def test_crewai_flow_config_update_boolean_conversion(self):
        """Test KasalFlowConfigUpdate boolean field conversion."""
        flow_data = {"flow_enabled": "true"}
        flow_update = KasalFlowConfigUpdate(**flow_data)
        assert flow_update.flow_enabled is True

        flow_data = {"flow_enabled": 0}
        flow_update = KasalFlowConfigUpdate(**flow_data)
        assert flow_update.flow_enabled is False

        flow_data = {"flow_enabled": 1}
        flow_update = KasalFlowConfigUpdate(**flow_data)
        assert flow_update.flow_enabled is True
