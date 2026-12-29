"""EngineConfigResponse and EngineConfigListResponse."""

from datetime import datetime

import pytest
from pydantic import ValidationError

from src.schemas.engine_config import EngineConfigListResponse, EngineConfigResponse


class TestEngineConfigResponse:
    """Test cases for EngineConfigResponse schema."""

    def test_valid_engine_config_response(self):
        """Test EngineConfigResponse with all required fields."""
        now = datetime.now()
        response_data = {
            "id": 1,
            "engine_name": "kasal",
            "engine_type": "workflow",
            "config_key": "flow_enabled",
            "config_value": "true",
            "enabled": True,
            "description": "CrewAI flow configuration",
            "created_at": now,
            "updated_at": now,
        }
        response = EngineConfigResponse(**response_data)
        assert response.id == 1
        assert response.engine_name == "kasal"
        assert response.engine_type == "workflow"
        assert response.config_key == "flow_enabled"
        assert response.config_value == "true"
        assert response.enabled is True
        assert response.description == "CrewAI flow configuration"
        assert response.created_at == now
        assert response.updated_at == now

    def test_engine_config_response_inheritance(self):
        """Test that EngineConfigResponse inherits from EngineConfigBase."""
        now = datetime.now()
        response_data = {
            "id": 2,
            "engine_name": "test_engine",
            "engine_type": "test",
            "config_key": "test_key",
            "config_value": "test_value",
            "created_at": now,
            "updated_at": now,
        }
        response = EngineConfigResponse(**response_data)

        # Should have all base class attributes
        assert hasattr(response, "engine_name")
        assert hasattr(response, "engine_type")
        assert hasattr(response, "config_key")
        assert hasattr(response, "config_value")
        assert hasattr(response, "enabled")
        assert hasattr(response, "description")

        # Should have response-specific attributes
        assert hasattr(response, "id")
        assert hasattr(response, "created_at")
        assert hasattr(response, "updated_at")

        # Should behave like base class with defaults
        assert response.enabled is True  # Default from base
        assert response.description is None  # Default from base

    def test_engine_config_response_missing_fields(self):
        """Test EngineConfigResponse validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            EngineConfigResponse(
                engine_name="test",
                engine_type="test",
                config_key="test_key",
                config_value="test_value",
            )

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        required_fields = {"id", "created_at", "updated_at"}
        assert required_fields.intersection(set(missing_fields)) == required_fields

    def test_engine_config_response_config(self):
        """Test EngineConfigResponse Config class."""
        assert hasattr(EngineConfigResponse, "model_config")
        assert EngineConfigResponse.model_config.get("from_attributes") is True

    def test_engine_config_response_id_conversion(self):
        """Test EngineConfigResponse with different ID types."""
        now = datetime.now()
        response_data = {
            "id": "123",  # String that can be converted to int
            "engine_name": "test",
            "engine_type": "test",
            "config_key": "test_key",
            "config_value": "test_value",
            "created_at": now,
            "updated_at": now,
        }
        response = EngineConfigResponse(**response_data)
        assert response.id == 123
        assert isinstance(response.id, int)

    def test_engine_config_response_datetime_conversion(self):
        """Test EngineConfigResponse with datetime string conversion."""
        response_data = {
            "id": 3,
            "engine_name": "datetime_test",
            "engine_type": "test",
            "config_key": "test_key",
            "config_value": "test_value",
            "created_at": "2023-01-01T12:00:00",
            "updated_at": "2023-01-01T12:30:00",
        }
        response = EngineConfigResponse(**response_data)
        assert isinstance(response.created_at, datetime)
        assert isinstance(response.updated_at, datetime)


class TestEngineConfigListResponse:
    """Test cases for EngineConfigListResponse schema."""

    def test_valid_engine_config_list_response(self):
        """Test EngineConfigListResponse with configs."""
        now = datetime.now()
        configs = [
            EngineConfigResponse(
                id=1,
                engine_name="kasal",
                engine_type="workflow",
                config_key="flow_enabled",
                config_value="true",
                created_at=now,
                updated_at=now,
            ),
            EngineConfigResponse(
                id=2,
                engine_name="databricks",
                engine_type="ai",
                config_key="model_endpoint",
                config_value="databricks-llama-4-maverick",
                enabled=False,
                created_at=now,
                updated_at=now,
            ),
        ]

        list_response_data = {"configs": configs, "count": 2}
        list_response = EngineConfigListResponse(**list_response_data)
        assert len(list_response.configs) == 2
        assert list_response.count == 2
        assert list_response.configs[0].id == 1
        assert list_response.configs[1].id == 2
        assert list_response.configs[0].enabled is True
        assert list_response.configs[1].enabled is False

    def test_engine_config_list_response_empty(self):
        """Test EngineConfigListResponse with empty config list."""
        list_response_data = {"configs": [], "count": 0}
        list_response = EngineConfigListResponse(**list_response_data)
        assert len(list_response.configs) == 0
        assert list_response.count == 0

    def test_engine_config_list_response_count_mismatch(self):
        """Test EngineConfigListResponse with mismatched count and list length."""
        now = datetime.now()
        configs = [
            EngineConfigResponse(
                id=1,
                engine_name="single_config",
                engine_type="test",
                config_key="test_key",
                config_value="test_value",
                created_at=now,
                updated_at=now,
            )
        ]

        # Count represents total available, not just current page
        list_response_data = {"configs": configs, "count": 50}
        list_response = EngineConfigListResponse(**list_response_data)
        assert len(list_response.configs) == 1
        assert list_response.count == 50

    def test_engine_config_list_response_missing_fields(self):
        """Test EngineConfigListResponse validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            EngineConfigListResponse(configs=[])

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "count" in missing_fields

        with pytest.raises(ValidationError) as exc_info:
            EngineConfigListResponse(count=0)

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "configs" in missing_fields
