"""SchemaResponse and SchemaListResponse."""

from datetime import datetime

import pytest
from pydantic import ValidationError

from src.schemas.schema import SchemaListResponse, SchemaResponse


class TestSchemaResponse:
    """Test cases for SchemaResponse schema."""

    def test_valid_schema_response(self):
        """Test SchemaResponse with all required fields."""
        now = datetime.now()
        data = {
            "id": 1,
            "name": "response_schema",
            "description": "Schema for response testing",
            "schema_type": "data_model",
            "schema_definition": {
                "type": "object",
                "properties": {"test": {"type": "string"}},
            },
            "created_at": now,
            "updated_at": now,
        }
        response = SchemaResponse(**data)
        assert response.id == 1
        assert response.name == "response_schema"
        assert response.description == "Schema for response testing"
        assert response.schema_type == "data_model"
        assert response.schema_definition["type"] == "object"
        assert response.created_at == now
        assert response.updated_at == now

        # Should inherit all base class defaults
        assert response.field_descriptions == {}
        assert response.keywords == []
        assert response.tools == []
        assert response.example_data is None

    def test_schema_response_config(self):
        """Test SchemaResponse model config."""
        assert hasattr(SchemaResponse, "model_config")
        assert SchemaResponse.model_config["from_attributes"] is True

    def test_schema_response_missing_fields(self):
        """Test SchemaResponse validation with missing fields."""
        now = datetime.now()
        with pytest.raises(ValidationError) as exc_info:
            SchemaResponse(
                name="incomplete_schema",
                description="Incomplete schema",
                schema_type="data_model",
                schema_definition={},
                created_at=now,
                updated_at=now,
            )

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "id" in missing_fields

    def test_schema_response_datetime_conversion(self):
        """Test SchemaResponse with datetime string conversion."""
        data = {
            "id": 2,
            "name": "datetime_schema",
            "description": "Schema with datetime conversion",
            "schema_type": "tool_config",
            "schema_definition": {"type": "string"},
            "created_at": "2023-01-01T10:00:00",
            "updated_at": "2023-01-01T11:00:00",
        }
        response = SchemaResponse(**data)
        assert response.id == 2
        assert isinstance(response.created_at, datetime)
        assert isinstance(response.updated_at, datetime)

    def test_schema_response_with_comprehensive_data(self):
        """Test SchemaResponse with comprehensive schema data."""
        now = datetime.now()
        data = {
            "id": 3,
            "name": "comprehensive_response",
            "description": "Comprehensive response schema",
            "schema_type": "data_model",
            "schema_definition": {
                "type": "object",
                "properties": {
                    "entities": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {"type": "string"},
                                "type": {"type": "string"},
                                "attributes": {"type": "object"},
                            },
                        },
                    }
                },
            },
            "field_descriptions": {
                "entities": "List of entity objects",
                "entities.id": "Entity identifier",
                "entities.type": "Entity type classification",
            },
            "keywords": ["entity", "response", "comprehensive"],
            "tools": ["entity_parser", "validator"],
            "example_data": {
                "entities": [
                    {"id": "1", "type": "person", "attributes": {"name": "John"}},
                    {
                        "id": "2",
                        "type": "organization",
                        "attributes": {"name": "ACME Corp"},
                    },
                ]
            },
            "created_at": now,
            "updated_at": now,
        }
        response = SchemaResponse(**data)
        assert response.id == 3
        assert response.name == "comprehensive_response"
        assert (
            len(
                response.schema_definition["properties"]["entities"]["items"][
                    "properties"
                ]
            )
            == 3
        )
        assert len(response.field_descriptions) == 3
        assert "entity_parser" in response.tools
        assert len(response.example_data["entities"]) == 2


class TestSchemaListResponse:
    """Test cases for SchemaListResponse schema."""

    def test_valid_schema_list_response(self):
        """Test SchemaListResponse with all fields."""
        now = datetime.now()
        schemas = [
            SchemaResponse(
                id=1,
                name="schema_1",
                description="First schema",
                schema_type="data_model",
                schema_definition={"type": "string"},
                created_at=now,
                updated_at=now,
            ),
            SchemaResponse(
                id=2,
                name="schema_2",
                description="Second schema",
                schema_type="tool_config",
                schema_definition={"type": "number"},
                created_at=now,
                updated_at=now,
            ),
        ]

        data = {"schemas": schemas, "count": 2}
        list_response = SchemaListResponse(**data)

        assert len(list_response.schemas) == 2
        assert list_response.count == 2
        assert list_response.schemas[0].name == "schema_1"
        assert list_response.schemas[1].name == "schema_2"
        assert list_response.schemas[0].schema_type == "data_model"
        assert list_response.schemas[1].schema_type == "tool_config"

    def test_empty_schema_list_response(self):
        """Test SchemaListResponse with empty schema list."""
        data = {"schemas": [], "count": 0}
        list_response = SchemaListResponse(**data)
        assert len(list_response.schemas) == 0
        assert list_response.count == 0

    def test_schema_list_response_missing_fields(self):
        """Test SchemaListResponse validation with missing fields."""
        now = datetime.now()
        schemas = [
            SchemaResponse(
                id=1,
                name="test_schema",
                description="Test schema",
                schema_type="data_model",
                schema_definition={"type": "string"},
                created_at=now,
                updated_at=now,
            )
        ]

        with pytest.raises(ValidationError) as exc_info:
            SchemaListResponse(schemas=schemas)

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "count" in missing_fields
