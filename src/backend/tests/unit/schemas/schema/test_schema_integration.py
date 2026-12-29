"""Schema-management schemas used together."""

from datetime import datetime

from src.schemas.schema import (
    SchemaCreate,
    SchemaListResponse,
    SchemaResponse,
    SchemaUpdate,
)


class TestSchemaIntegration:
    """Integration tests for schema schema interactions."""

    def test_schema_management_workflow(self):
        """Test complete schema management workflow."""
        # Create schema
        create_data = {
            "name": "user_registration",
            "description": "Schema for user registration data",
            "schema_type": "data_model",
            "schema_definition": {
                "type": "object",
                "properties": {
                    "username": {"type": "string", "minLength": 3, "maxLength": 50},
                    "email": {"type": "string", "format": "email"},
                    "password": {"type": "string", "minLength": 8},
                    "age": {"type": "integer", "minimum": 13, "maximum": 120},
                },
                "required": ["username", "email", "password"],
            },
            "field_descriptions": {
                "username": "Unique username for the account",
                "email": "Valid email address for notifications",
                "password": "Secure password (minimum 8 characters)",
                "age": "User's age (optional, must be 13 or older)",
            },
            "keywords": ["user", "registration", "validation", "form"],
            "tools": ["form_validator", "password_checker"],
        }
        create_schema = SchemaCreate(**create_data)

        # Update schema
        update_data = {
            "description": "Updated schema for user registration with additional fields",
            "schema_definition": {
                "type": "object",
                "properties": {
                    "username": {"type": "string", "minLength": 3, "maxLength": 50},
                    "email": {"type": "string", "format": "email"},
                    "password": {
                        "type": "string",
                        "minLength": 10,
                    },  # Increased minimum
                    "age": {"type": "integer", "minimum": 13, "maximum": 120},
                    "phone": {
                        "type": "string",
                        "pattern": "^\\+?[1-9]\\d{1,14}$",
                    },  # Added field
                },
                "required": ["username", "email", "password"],
            },
            "field_descriptions": {
                "username": "Unique username for the account",
                "email": "Valid email address for notifications",
                "password": "Secure password (minimum 10 characters)",  # Updated
                "age": "User's age (optional, must be 13 or older)",
                "phone": "Optional phone number in international format",  # Added
            },
            "keywords": [
                "user",
                "registration",
                "validation",
                "form",
                "phone",
            ],  # Added keyword
            "tools": [
                "form_validator",
                "password_checker",
                "phone_validator",
            ],  # Added tool
        }
        update_schema = SchemaUpdate(**update_data)

        # Simulate database entity
        now = datetime.now()
        db_data = {
            "id": 1,
            "name": create_schema.name,
            "description": update_data["description"],
            "schema_type": create_schema.schema_type,
            "schema_definition": update_data["schema_definition"],
            "field_descriptions": update_data["field_descriptions"],
            "keywords": update_data["keywords"],
            "tools": update_data["tools"],
            "example_data": {
                "username": "john_doe",
                "email": "john@example.com",
                "password": "securepass123",
                "age": 25,
                "phone": "+1234567890",
            },
            "created_at": now,
            "updated_at": now,
        }
        schema_response = SchemaResponse(**db_data)

        # Verify the complete workflow
        assert create_schema.name == "user_registration"
        assert (
            create_schema.schema_definition["properties"]["password"]["minLength"] == 8
        )
        assert len(create_schema.field_descriptions) == 4
        assert len(create_schema.tools) == 2

        assert (
            update_schema.description
            == "Updated schema for user registration with additional fields"
        )
        assert (
            update_schema.schema_definition["properties"]["password"]["minLength"] == 10
        )
        assert "phone" in update_schema.schema_definition["properties"]
        assert "phone_validator" in update_schema.tools

        assert schema_response.id == 1
        assert schema_response.name == "user_registration"
        assert (
            schema_response.schema_definition["properties"]["phone"]["pattern"]
            == "^\\+?[1-9]\\d{1,14}$"
        )
        assert schema_response.example_data["phone"] == "+1234567890"

    def test_schema_type_scenarios(self):
        """Test different schema type scenarios."""
        # Data model schema
        data_model = SchemaCreate(
            name="product_catalog",
            description="Schema for product catalog entries",
            schema_type="data_model",
            schema_definition={
                "type": "object",
                "properties": {
                    "id": {"type": "string"},
                    "name": {"type": "string"},
                    "price": {"type": "number", "minimum": 0},
                    "categories": {"type": "array", "items": {"type": "string"}},
                    "in_stock": {"type": "boolean"},
                },
            },
            keywords=["product", "catalog", "ecommerce"],
        )
        assert data_model.schema_type == "data_model"
        assert data_model.schema_definition["properties"]["price"]["minimum"] == 0

        # Tool configuration schema
        tool_config = SchemaCreate(
            name="api_endpoint_config",
            description="Configuration schema for API endpoints",
            schema_type="tool_config",
            schema_definition={
                "type": "object",
                "properties": {
                    "url": {"type": "string", "format": "uri"},
                    "method": {
                        "type": "string",
                        "enum": ["GET", "POST", "PUT", "DELETE"],
                    },
                    "headers": {"type": "object"},
                    "timeout": {"type": "integer", "minimum": 1, "maximum": 300},
                    "retry_count": {"type": "integer", "minimum": 0, "maximum": 5},
                },
            },
            tools=["api_client", "request_builder"],
            keywords=["api", "configuration", "http"],
        )
        assert tool_config.schema_type == "tool_config"
        assert tool_config.schema_definition["properties"]["method"]["enum"] == [
            "GET",
            "POST",
            "PUT",
            "DELETE",
        ]
        assert "api_client" in tool_config.tools

    def test_schema_validation_scenarios(self):
        """Test different schema validation scenarios."""
        # JSON Schema with complex validation rules
        validation_schema = SchemaCreate(
            name="complex_validation",
            description="Schema with complex validation rules",
            schema_type="data_model",
            schema_definition={
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "pattern": "^[A-Za-z\\s]+$",
                        "minLength": 2,
                        "maxLength": 100,
                    },
                    "email": {"type": "string", "format": "email"},
                    "age": {"type": "integer", "minimum": 0, "maximum": 150},
                    "preferences": {
                        "type": "object",
                        "properties": {
                            "theme": {
                                "type": "string",
                                "enum": ["light", "dark", "auto"],
                            },
                            "language": {
                                "type": "string",
                                "pattern": "^[a-z]{2}(-[A-Z]{2})?$",
                            },
                            "notifications": {
                                "type": "object",
                                "properties": {
                                    "email": {"type": "boolean"},
                                    "push": {"type": "boolean"},
                                    "sms": {"type": "boolean"},
                                },
                                "additionalProperties": False,
                            },
                        },
                        "required": ["theme", "language"],
                    },
                },
                "required": ["name", "email"],
                "additionalProperties": False,
            },
            field_descriptions={
                "name": "Full name (letters and spaces only)",
                "email": "Valid email address",
                "age": "Age in years (0-150)",
                "preferences.theme": "UI theme preference",
                "preferences.language": "Language code (ISO 639-1 format)",
                "preferences.notifications": "Notification preferences",
            },
        )
        assert validation_schema.name == "complex_validation"
        assert (
            validation_schema.schema_definition["properties"]["name"]["pattern"]
            == "^[A-Za-z\\s]+$"
        )
        assert validation_schema.schema_definition["properties"]["preferences"][
            "required"
        ] == ["theme", "language"]
        assert len(validation_schema.field_descriptions) == 6

    def test_schema_list_management(self):
        """Test schema list management workflow."""
        now = datetime.now()

        # Create multiple schemas of different types
        schemas = []
        schema_types = ["data_model", "tool_config", "data_model", "tool_config"]

        for i, schema_type in enumerate(schema_types):
            schema_data = {
                "id": i + 1,
                "name": f"{schema_type}_schema_{i + 1}",
                "description": f"Schema {i + 1} of type {schema_type}",
                "schema_type": schema_type,
                "schema_definition": {
                    "type": "object" if schema_type == "data_model" else "string"
                },
                "keywords": [schema_type, f"test_{i + 1}"],
                "created_at": now,
                "updated_at": now,
            }
            schemas.append(SchemaResponse(**schema_data))

        # Create list response
        list_response = SchemaListResponse(schemas=schemas, count=len(schemas))

        # Verify list management
        assert list_response.count == 4
        assert len(list_response.schemas) == 4

        # Test filtering by schema type
        data_model_schemas = [
            s for s in list_response.schemas if s.schema_type == "data_model"
        ]
        tool_config_schemas = [
            s for s in list_response.schemas if s.schema_type == "tool_config"
        ]

        assert len(data_model_schemas) == 2
        assert len(tool_config_schemas) == 2
        assert data_model_schemas[0].name == "data_model_schema_1"
        assert tool_config_schemas[0].name == "tool_config_schema_2"

        # Test searching by keywords
        schemas_with_test_1 = [
            s for s in list_response.schemas if "test_1" in s.keywords
        ]
        assert len(schemas_with_test_1) == 1
        assert schemas_with_test_1[0].name == "data_model_schema_1"
