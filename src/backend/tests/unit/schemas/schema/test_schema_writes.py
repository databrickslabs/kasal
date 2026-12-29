"""SchemaBase, SchemaCreate and SchemaUpdate validation."""

import pytest
from pydantic import ValidationError

from src.schemas.schema import SchemaBase, SchemaCreate, SchemaUpdate


class TestSchemaBase:
    """Test cases for SchemaBase schema."""

    def test_valid_schema_base_minimal(self):
        """Test SchemaBase with minimal required fields."""
        data = {
            "name": "user_profile",
            "description": "Schema for user profile data",
            "schema_type": "data_model",
            "schema_definition": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "email": {"type": "string", "format": "email"},
                },
                "required": ["name", "email"],
            },
        }
        schema = SchemaBase(**data)
        assert schema.name == "user_profile"
        assert schema.description == "Schema for user profile data"
        assert schema.schema_type == "data_model"
        assert schema.schema_definition["type"] == "object"
        assert len(schema.schema_definition["properties"]) == 2
        assert schema.field_descriptions == {}  # Default
        assert schema.keywords == []  # Default
        assert schema.tools == []  # Default
        assert schema.example_data is None  # Default

    def test_valid_schema_base_full(self):
        """Test SchemaBase with all fields specified."""
        data = {
            "name": "api_response",
            "description": "Schema for API response format",
            "schema_type": "tool_config",
            "schema_definition": {
                "type": "object",
                "properties": {
                    "status": {"type": "string", "enum": ["success", "error"]},
                    "data": {"type": "object"},
                    "message": {"type": "string"},
                    "timestamp": {"type": "string", "format": "date-time"},
                },
                "required": ["status"],
            },
            "field_descriptions": {
                "status": "Response status indicator",
                "data": "Response payload data",
                "message": "Human-readable message",
                "timestamp": "Response generation timestamp",
            },
            "keywords": ["api", "response", "rest", "json"],
            "tools": ["api_client", "response_validator"],
            "example_data": {
                "status": "success",
                "data": {"id": 123, "name": "example"},
                "message": "Request processed successfully",
                "timestamp": "2023-12-01T12:00:00Z",
            },
        }
        schema = SchemaBase(**data)
        assert schema.name == "api_response"
        assert schema.description == "Schema for API response format"
        assert schema.schema_type == "tool_config"
        assert schema.schema_definition["properties"]["status"]["enum"] == [
            "success",
            "error",
        ]
        assert len(schema.field_descriptions) == 4
        assert schema.field_descriptions["status"] == "Response status indicator"
        assert schema.keywords == ["api", "response", "rest", "json"]
        assert schema.tools == ["api_client", "response_validator"]
        assert schema.example_data["status"] == "success"
        assert schema.example_data["data"]["id"] == 123

    def test_schema_base_missing_required_fields(self):
        """Test SchemaBase validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            SchemaBase(name="incomplete_schema")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "description" in missing_fields
        assert "schema_type" in missing_fields
        assert "schema_definition" in missing_fields

    def test_schema_base_empty_collections(self):
        """Test SchemaBase with empty collections."""
        data = {
            "name": "empty_collections",
            "description": "Schema with empty collections",
            "schema_type": "data_model",
            "schema_definition": {"type": "object"},
            "field_descriptions": {},
            "keywords": [],
            "tools": [],
        }
        schema = SchemaBase(**data)
        assert schema.field_descriptions == {}
        assert schema.keywords == []
        assert schema.tools == []

    def test_schema_base_complex_schema_definition(self):
        """Test SchemaBase with complex nested schema definition."""
        complex_definition = {
            "type": "object",
            "properties": {
                "user": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "integer"},
                        "profile": {
                            "type": "object",
                            "properties": {
                                "name": {"type": "string"},
                                "preferences": {
                                    "type": "object",
                                    "properties": {
                                        "theme": {
                                            "type": "string",
                                            "enum": ["light", "dark"],
                                        },
                                        "notifications": {"type": "boolean"},
                                    },
                                },
                            },
                        },
                    },
                },
                "metadata": {
                    "type": "object",
                    "properties": {
                        "version": {"type": "string"},
                        "created_at": {"type": "string", "format": "date-time"},
                    },
                },
            },
            "required": ["user"],
            "additionalProperties": False,
        }

        data = {
            "name": "complex_nested",
            "description": "Complex nested schema structure",
            "schema_type": "data_model",
            "schema_definition": complex_definition,
        }
        schema = SchemaBase(**data)
        assert schema.schema_definition == complex_definition
        assert schema.schema_definition["properties"]["user"]["properties"]["profile"][
            "properties"
        ]["preferences"]
        assert schema.schema_definition["additionalProperties"] is False


class TestSchemaCreate:
    """Test cases for SchemaCreate schema."""

    def test_schema_create_inheritance(self):
        """Test that SchemaCreate inherits from SchemaBase."""
        data = {
            "name": "create_test",
            "description": "Schema for creation testing",
            "schema_type": "data_model",
            "schema_definition": {"type": "string"},
        }
        create_schema = SchemaCreate(**data)

        # Should have all base class attributes
        assert hasattr(create_schema, "name")
        assert hasattr(create_schema, "description")
        assert hasattr(create_schema, "schema_type")
        assert hasattr(create_schema, "schema_definition")
        assert hasattr(create_schema, "field_descriptions")
        assert hasattr(create_schema, "keywords")
        assert hasattr(create_schema, "tools")
        assert hasattr(create_schema, "example_data")

        # Should behave like base class
        assert create_schema.name == "create_test"
        assert create_schema.description == "Schema for creation testing"
        assert create_schema.schema_type == "data_model"
        assert create_schema.schema_definition == {"type": "string"}

    def test_schema_create_with_legacy_field(self):
        """Test SchemaCreate with legacy_schema_json field."""
        data = {
            "name": "legacy_test",
            "description": "Schema with legacy field",
            "schema_type": "tool_config",
            "schema_definition": {},  # Empty
            "legacy_schema_json": {
                "type": "object",
                "properties": {"legacy": {"type": "string"}},
            },
        }
        create_schema = SchemaCreate(**data)
        assert hasattr(create_schema, "legacy_schema_json")
        assert create_schema.legacy_schema_json["type"] == "object"

    def test_schema_create_legacy_migration(self):
        """Test SchemaCreate legacy field migration via validator."""
        data = {
            "name": "migration_test",
            "description": "Test legacy field migration",
            "schema_type": "data_model",
            "schema_definition": {},  # Empty initially
            "legacy_schema_json": {"type": "array", "items": {"type": "string"}},
        }
        create_schema = SchemaCreate(**data)
        # The validator should migrate legacy_schema_json to schema_definition
        assert create_schema.schema_definition == {
            "type": "array",
            "items": {"type": "string"},
        }

    def test_schema_create_no_legacy_migration_when_definition_exists(self):
        """Test that legacy migration doesn't override existing schema_definition."""
        data = {
            "name": "no_migration_test",
            "description": "Test no migration when definition exists",
            "schema_type": "data_model",
            "schema_definition": {"type": "number"},  # Has value
            "legacy_schema_json": {"type": "string"},  # Should not override
        }
        create_schema = SchemaCreate(**data)
        # Should keep the original schema_definition
        assert create_schema.schema_definition == {"type": "number"}

    def test_schema_create_with_comprehensive_data(self):
        """Test SchemaCreate with comprehensive schema data."""
        data = {
            "name": "comprehensive_schema",
            "description": "Comprehensive schema for testing",
            "schema_type": "data_model",
            "schema_definition": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer", "minimum": 1},
                    "name": {"type": "string", "minLength": 1, "maxLength": 100},
                    "tags": {
                        "type": "array",
                        "items": {"type": "string"},
                        "uniqueItems": True,
                    },
                },
            },
            "field_descriptions": {
                "id": "Unique identifier",
                "name": "Display name",
                "tags": "Associated tags",
            },
            "keywords": ["comprehensive", "testing", "validation"],
            "tools": ["validator", "serializer"],
            "example_data": {"id": 1, "name": "Test Item", "tags": ["test", "example"]},
        }
        create_schema = SchemaCreate(**data)
        assert create_schema.name == "comprehensive_schema"
        assert create_schema.schema_definition["properties"]["name"]["maxLength"] == 100
        assert len(create_schema.field_descriptions) == 3
        assert len(create_schema.keywords) == 3
        assert create_schema.example_data["tags"] == ["test", "example"]


class TestSchemaUpdate:
    """Test cases for SchemaUpdate schema."""

    def test_schema_update_all_optional(self):
        """Test that all SchemaUpdate fields are optional."""
        update = SchemaUpdate()
        assert update.name is None
        assert update.description is None
        assert update.schema_type is None
        assert update.schema_definition is None
        assert update.field_descriptions is None
        assert update.keywords is None
        assert update.tools is None
        assert update.example_data is None
        assert update.legacy_schema_json is None

    def test_schema_update_partial(self):
        """Test SchemaUpdate with partial fields."""
        update_data = {
            "description": "Updated schema description",
            "keywords": ["updated", "modified"],
        }
        update = SchemaUpdate(**update_data)
        assert update.description == "Updated schema description"
        assert update.keywords == ["updated", "modified"]
        assert update.name is None
        assert update.schema_definition is None

    def test_schema_update_full(self):
        """Test SchemaUpdate with all fields."""
        update_data = {
            "name": "updated_schema",
            "description": "Fully updated schema",
            "schema_type": "tool_config",
            "schema_definition": {
                "type": "object",
                "properties": {"updated_field": {"type": "string"}},
            },
            "field_descriptions": {"updated_field": "An updated field"},
            "keywords": ["updated", "new", "version"],
            "tools": ["new_tool", "updated_tool"],
            "example_data": {"updated_field": "example value"},
        }
        update = SchemaUpdate(**update_data)
        assert update.name == "updated_schema"
        assert update.description == "Fully updated schema"
        assert update.schema_type == "tool_config"
        assert (
            update.schema_definition["properties"]["updated_field"]["type"] == "string"
        )
        assert update.field_descriptions["updated_field"] == "An updated field"
        assert update.keywords == ["updated", "new", "version"]
        assert update.tools == ["new_tool", "updated_tool"]
        assert update.example_data["updated_field"] == "example value"

    def test_schema_update_none_values(self):
        """Test SchemaUpdate with explicit None values."""
        update_data = {
            "name": None,
            "description": None,
            "schema_definition": None,
            "keywords": None,
        }
        update = SchemaUpdate(**update_data)
        assert update.name is None
        assert update.description is None
        assert update.schema_definition is None
        assert update.keywords is None

    def test_schema_update_empty_collections(self):
        """Test SchemaUpdate with empty collections."""
        update_data = {"field_descriptions": {}, "keywords": [], "tools": []}
        update = SchemaUpdate(**update_data)
        assert update.field_descriptions == {}
        assert update.keywords == []
        assert update.tools == []

    def test_schema_update_with_legacy_field(self):
        """Test SchemaUpdate with legacy_schema_json field."""
        update_data = {
            "description": "Updated with legacy field",
            "legacy_schema_json": {"type": "boolean"},
        }
        update = SchemaUpdate(**update_data)
        assert update.description == "Updated with legacy field"
        assert update.legacy_schema_json == {"type": "boolean"}
