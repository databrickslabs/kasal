"""EngineConfigBase field defaults and validation."""

import pytest
from pydantic import ValidationError

from src.schemas.engine_config import EngineConfigBase


class TestEngineConfigBase:
    """Test cases for EngineConfigBase schema."""

    def test_valid_engine_config_base_minimal(self):
        """Test EngineConfigBase with minimal required fields."""
        config_data = {
            "engine_name": "kasal",
            "engine_type": "workflow",
            "config_key": "flow_enabled",
            "config_value": "true",
        }
        config = EngineConfigBase(**config_data)
        assert config.engine_name == "kasal"
        assert config.engine_type == "workflow"
        assert config.config_key == "flow_enabled"
        assert config.config_value == "true"
        assert config.enabled is True  # Default value
        assert config.description is None

    def test_valid_engine_config_base_full(self):
        """Test EngineConfigBase with all fields."""
        config_data = {
            "engine_name": "databricks",
            "engine_type": "ai",
            "config_key": "model_endpoint",
            "config_value": "databricks-llama-4-maverick",
            "enabled": False,
            "description": "Configuration for Databricks LLM model endpoint",
        }
        config = EngineConfigBase(**config_data)
        assert config.engine_name == "databricks"
        assert config.engine_type == "ai"
        assert config.config_key == "model_endpoint"
        assert config.config_value == "databricks-llama-4-maverick"
        assert config.enabled is False
        assert config.description == "Configuration for Databricks LLM model endpoint"

    def test_engine_config_base_missing_required_fields(self):
        """Test EngineConfigBase validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            EngineConfigBase(engine_name="test", engine_type="workflow")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "config_key" in missing_fields
        assert "config_value" in missing_fields

    def test_engine_config_base_empty_strings(self):
        """Test EngineConfigBase with empty strings."""
        config_data = {
            "engine_name": "",
            "engine_type": "",
            "config_key": "",
            "config_value": "",
        }
        config = EngineConfigBase(**config_data)
        assert config.engine_name == ""
        assert config.engine_type == ""
        assert config.config_key == ""
        assert config.config_value == ""

    def test_engine_config_base_various_engines(self):
        """Test EngineConfigBase with various engine configurations."""
        engine_configs = [
            {
                "engine_name": "kasal",
                "engine_type": "workflow",
                "config_key": "parallel_execution",
                "config_value": "true",
                "description": "Enable parallel task execution",
            },
            {
                "engine_name": "langchain",
                "engine_type": "ai",
                "config_key": "temperature",
                "config_value": "0.7",
                "description": "Model temperature setting",
            },
            {
                "engine_name": "pandas",
                "engine_type": "processing",
                "config_key": "max_rows",
                "config_value": "10000",
                "description": "Maximum rows to process",
            },
            {
                "engine_name": "postgresql",
                "engine_type": "database",
                "config_key": "connection_pool_size",
                "config_value": "20",
                "description": "Database connection pool size",
            },
        ]

        for engine_config in engine_configs:
            config = EngineConfigBase(**engine_config)
            assert config.engine_name == engine_config["engine_name"]
            assert config.engine_type == engine_config["engine_type"]
            assert config.config_key == engine_config["config_key"]
            assert config.config_value == engine_config["config_value"]

    def test_engine_config_base_json_config_values(self):
        """Test EngineConfigBase with JSON string config values."""
        json_configs = [
            {
                "config_key": "model_params",
                "config_value": '{"temperature": 0.7, "max_tokens": 1000}',
            },
            {
                "config_key": "database_settings",
                "config_value": '{"host": "localhost", "port": 5432, "ssl": true}',
            },
            {
                "config_key": "feature_flags",
                "config_value": '["experimental_mode", "beta_features", "debug_logging"]',
            },
            {
                "config_key": "nested_config",
                "config_value": '{"api": {"timeout": 30, "retries": 3}, "cache": {"ttl": 3600}}',
            },
        ]

        for json_config in json_configs:
            config_data = {
                "engine_name": "test_engine",
                "engine_type": "test",
                "config_key": json_config["config_key"],
                "config_value": json_config["config_value"],
            }
            config = EngineConfigBase(**config_data)
            assert config.config_value == json_config["config_value"]

    def test_engine_config_base_boolean_conversion(self):
        """Test EngineConfigBase boolean field conversion."""
        config_data = {
            "engine_name": "test",
            "engine_type": "test",
            "config_key": "test_key",
            "config_value": "test_value",
            "enabled": "true",
        }
        config = EngineConfigBase(**config_data)
        assert config.enabled is True

        config_data["enabled"] = 0
        config = EngineConfigBase(**config_data)
        assert config.enabled is False

        config_data["enabled"] = 1
        config = EngineConfigBase(**config_data)
        assert config.enabled is True
