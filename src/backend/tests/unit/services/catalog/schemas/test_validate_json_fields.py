"""SchemaService._validate_json_fields."""

import pytest

from .support import validate_with_instance


class TestSchemaServiceValidateJsonFields:
    """SchemaService._validate_json_fields on the real method."""

    def test_validate_json_fields_valid_json_strings(self):
        """Test JSON validation with valid JSON strings."""
        data = {
            "schema_definition": '{"type": "object", "properties": {}}',
            "field_descriptions": '{"field1": "Description"}',
            "example_data": '{"field1": "value"}',
            "keywords": '["keyword1", "keyword2"]',
            "tools": '["tool1", "tool2"]',
        }

        # Execute - should not raise exception
        validate_with_instance(data)

        # Verify JSON strings were parsed
        assert isinstance(data["schema_definition"], dict)
        assert isinstance(data["field_descriptions"], dict)
        assert isinstance(data["example_data"], dict)
        assert isinstance(data["keywords"], list)
        assert isinstance(data["tools"], list)

    def test_validate_json_fields_valid_objects(self):
        """Test JSON validation with already parsed objects."""
        data = {
            "schema_definition": {"type": "object", "properties": {}},
            "field_descriptions": {"field1": "Description"},
            "example_data": {"field1": "value"},
            "keywords": ["keyword1", "keyword2"],
            "tools": ["tool1", "tool2"],
        }

        # Execute - should not raise exception
        validate_with_instance(data)

        # Verify objects remain as objects
        assert isinstance(data["schema_definition"], dict)
        assert isinstance(data["field_descriptions"], dict)
        assert isinstance(data["example_data"], dict)
        assert isinstance(data["keywords"], list)
        assert isinstance(data["tools"], list)

    def test_validate_json_fields_invalid_json_string(self):
        """Test JSON validation with invalid JSON string."""
        data = {
            "schema_definition": '{"type": "object", "properties":}'  # Invalid JSON
        }

        # Execute and verify exception
        with pytest.raises(ValueError) as exc_info:
            validate_with_instance(data)

        assert "Schema definition contains invalid JSON" in str(exc_info.value)

    def test_validate_json_fields_array_conversion(self):
        """Test JSON validation with array field conversion after string parsing."""
        data = {
            "keywords": '["valid", "list"]',  # Valid JSON string, should parse then remain
            "tools": {"not": "a_list"},  # Invalid type, should convert to empty list
        }

        # Execute - should parse JSON strings then convert invalid types to empty lists
        validate_with_instance(data)

        # Verify valid JSON string was parsed, invalid converts to empty list
        assert data["keywords"] == ["valid", "list"]
        assert data["tools"] == []

    def test_validate_json_fields_invalid_object_type(self):
        """Test JSON validation with invalid object types."""
        data = {"schema_definition": ["not", "an", "object"]}  # Should be dict

        # Execute and verify exception
        with pytest.raises(ValueError) as exc_info:
            validate_with_instance(data)

        assert "Schema definition must be a valid JSON object" in str(exc_info.value)

    def test_validate_json_fields_empty_schema_definition(self):
        """Test JSON validation with empty schema definition."""
        data = {"schema_definition": {}}

        # Execute and verify exception (now that the bug is fixed)
        with pytest.raises(ValueError) as exc_info:
            validate_with_instance(data)

        assert "Schema definition cannot be empty" in str(exc_info.value)

    def test_validate_json_fields_none_values(self):
        """Test JSON validation with None values."""
        data = {
            "schema_definition": None,
            "field_descriptions": None,
            "example_data": None,
            "keywords": None,
            "tools": None,
        }

        # Execute - should not raise exception
        validate_with_instance(data)

        # Verify None values remain None
        assert data["schema_definition"] is None
        assert data["field_descriptions"] is None
        assert data["example_data"] is None
        assert data["keywords"] is None
        assert data["tools"] is None

    def test_validate_json_fields_mixed_valid_invalid(self):
        """Test JSON validation with mix of valid and invalid fields."""
        data = {
            "schema_definition": {"type": "object", "properties": {}},  # Valid
            "field_descriptions": '{"field1": "desc"',  # Invalid JSON
            "keywords": ["valid", "list"],  # Valid
        }

        # Execute and verify exception for the invalid field
        with pytest.raises(ValueError) as exc_info:
            validate_with_instance(data)

        assert "Field descriptions contains invalid JSON" in str(exc_info.value)

    def test_validate_json_fields_field_descriptions_invalid_type(self):
        """Test JSON validation with field_descriptions as invalid type."""
        data = {"field_descriptions": ["not", "a", "dict"]}

        # Execute and verify exception
        with pytest.raises(ValueError) as exc_info:
            validate_with_instance(data)

        assert "Field descriptions must be a valid JSON object" in str(exc_info.value)

    def test_validate_json_fields_example_data_valid_dict(self):
        """Test JSON validation with example_data as valid dict."""
        data = {"example_data": {"field1": "value1", "field2": 123}}

        # Execute - should not raise exception
        validate_with_instance(data)

        # Verify dict remains as dict
        assert isinstance(data["example_data"], dict)
        assert data["example_data"]["field1"] == "value1"
        assert data["example_data"]["field2"] == 123

    def test_validate_json_fields_all_json_field_types(self):
        """Test JSON validation covers all JSON field types mentioned in the method."""
        data = {
            "schema_definition": '{"type": "object"}',
            "field_descriptions": '{"field1": "desc"}',
            "example_data": '{"example": "value"}',
            "keywords": '["key1", "key2"]',
            "tools": '["tool1"]',
        }

        # Execute - should not raise exception
        validate_with_instance(data)

        # Verify all fields were processed
        for field in [
            "schema_definition",
            "field_descriptions",
            "example_data",
            "keywords",
            "tools",
        ]:
            assert field in data
            assert data[field] is not None

    def test_validate_json_fields_empty_data(self):
        """Test JSON validation with empty data dictionary."""
        data = {}

        # Execute - should not raise exception
        validate_with_instance(data)

        # Verify data remains empty
        assert data == {}
