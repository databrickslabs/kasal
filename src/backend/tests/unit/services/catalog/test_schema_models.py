"""get_pydantic_class_from_name: schema lookup, model building and each field type."""

from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from pydantic import BaseModel

from src.core.exceptions import NotFoundError
from src.services.catalog.schema_models import get_pydantic_class_from_name

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestGetPydanticClassFromName:
    """Test cases for get_pydantic_class_from_name function."""

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_schema_not_found(self, mock_uow_class):
        """Test when schema is not found in database."""
        # SchemaService.get_schema_by_name raises NotFoundError for a missing name
        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name.side_effect = NotFoundError(
            detail="Schema with name 'NonExistentSchema' not found"
        )

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("NonExistentSchema")

        assert result is None
        mock_uow.get_schema_by_name.assert_called_once_with("NonExistentSchema")

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_invalid_schema_definition(self, mock_uow_class):
        """Test when schema has invalid definition."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = None
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("InvalidSchema")

        assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_simple_types(self, mock_uow_class):
        """Test creating Pydantic model with simple field types."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {
                "name": {"type": "string"},
                "age": {"type": "integer"},
                "height": {"type": "number"},
                "is_active": {"type": "boolean"},
            },
            "required": ["name", "age"],
            "description": "Test model",
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("SimpleSchema")

        assert result is not None
        assert issubclass(result, BaseModel)
        assert result.__name__ == "SimpleSchema"
        assert result.__doc__ == "Test model"

        # Test field types
        fields = result.model_fields
        assert "name" in fields
        assert "age" in fields
        assert "height" in fields
        assert "is_active" in fields

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_array_types(self, mock_uow_class):
        """Test creating Pydantic model with array field types."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {
                "tags": {"type": "array", "items": {"type": "string"}},
                "scores": {"type": "array", "items": {"type": "integer"}},
                "prices": {"type": "array", "items": {"type": "number"}},
                "flags": {"type": "array", "items": {"type": "boolean"}},
                "misc": {"type": "array", "items": {"type": "unknown"}},
            },
            "required": [],
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("ArraySchema")

        assert result is not None
        assert issubclass(result, BaseModel)

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_object_and_any_types(self, mock_uow_class):
        """Test creating Pydantic model with object and any types."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {"metadata": {"type": "object"}, "data": {"type": "unknown"}},
            "required": [],
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("ObjectSchema")

        assert result is not None
        assert issubclass(result, BaseModel)

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_nullable_fields(self, mock_uow_class):
        """Test creating Pydantic model with nullable fields."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {
                "name": {"type": "string", "nullable": True},
                "age": {"type": "integer", "nullable": False},
            },
            "required": ["age"],
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("NullableSchema")

        assert result is not None
        assert issubclass(result, BaseModel)

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_creation_error(self, mock_uow_class):
        """Test when Pydantic model creation fails."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        with patch(
            "src.services.catalog.schema_converter.create_model",
            side_effect=Exception("Model creation failed"),
        ):
            result = await get_pydantic_class_from_name("ErrorSchema")

        assert result is None

        # Note: With async context manager, initialization is handled differently

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_field_definition_error(self, mock_uow_class):
        """Test when field definition causes an error."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {"bad_field": {"type": "invalid_type_that_causes_error"}},
            "required": ["bad_field"],
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        # This should not crash and should create a model with Any type for the problematic field
        result = await get_pydantic_class_from_name("ErrorFieldSchema")

        assert result is not None
        assert issubclass(result, BaseModel)

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_general_exception(self, mock_uow_class):
        """Test when a general exception occurs during schema lookup."""
        # The schema lookup itself fails
        mock_uow_class.return_value.get_schema_by_name = AsyncMock(
            side_effect=RuntimeError("Database connection failed")
        )

        result = await get_pydantic_class_from_name("ExceptionSchema")

        assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_schema_definition_not_dict(self, mock_uow_class):
        """Test when schema definition is not a dictionary."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = "not a dict"  # Invalid format
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("InvalidFormatSchema")

        assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_empty_properties(self, mock_uow_class):
        """Test creating Pydantic model with empty properties."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {},  # Empty properties
            "required": [],
            "description": "Empty model",
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("EmptySchema")

        assert result is not None
        assert issubclass(result, BaseModel)
        assert result.__name__ == "EmptySchema"
        assert result.__doc__ == "Empty model"

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_no_description(self, mock_uow_class):
        """Test creating Pydantic model without description."""
        # Create async context manager mock
        mock_uow = AsyncMock()
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
            # No description field
        }
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock the context manager
        mock_uow_class.return_value = mock_uow

        result = await get_pydantic_class_from_name("NoDescSchema")

        assert result is not None
        assert issubclass(result, BaseModel)
        assert result.__doc__ == "Model for NoDescSchema"  # Default description


class TestGetPydanticClassFromNameFieldTypes:
    """Tests for field type branches in get_pydantic_class_from_name."""

    def _make_schema_def(self, properties: dict, required: list = None) -> dict:
        return {
            "properties": properties,
            "required": required or [],
        }

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_string_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"name": {"type": "string"}}, required=["name"]
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("TestSchema")
        assert result is not None
        instance = result(name="Alice")
        assert instance.name == "Alice"

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_integer_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"count": {"type": "integer"}}, required=["count"]
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("IntSchema")
        assert result is not None
        instance = result(count=5)
        assert instance.count == 5

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_number_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"value": {"type": "number"}}, required=["value"]
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("NumSchema")
        assert result is not None
        instance = result(value=3.14)
        assert instance.value == pytest.approx(3.14)

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_boolean_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"active": {"type": "boolean"}}, required=["active"]
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("BoolSchema")
        assert result is not None
        instance = result(active=True)
        assert instance.active is True

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_array_of_strings_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"tags": {"type": "array", "items": {"type": "string"}}}, required=["tags"]
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("ArrayStringSchema")
        assert result is not None
        instance = result(tags=["a", "b"])
        assert instance.tags == ["a", "b"]

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_array_of_integers_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"scores": {"type": "array", "items": {"type": "integer"}}},
            required=["scores"],
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("ArrayIntSchema")
        assert result is not None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_array_of_numbers_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"values": {"type": "array", "items": {"type": "number"}}},
            required=["values"],
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("ArrayNumSchema")
        assert result is not None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_array_of_booleans_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"flags": {"type": "array", "items": {"type": "boolean"}}},
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("ArrayBoolSchema")
        assert result is not None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_array_of_unknown_type_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"items": {"type": "array", "items": {"type": "object"}}},
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("ArrayAnySchema")
        assert result is not None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_object_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"meta": {"type": "object"}},
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("ObjectSchema")
        assert result is not None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_unknown_field_type_falls_back_to_any(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"data": {"type": "unknown_type"}},
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("UnknownTypeSchema")
        assert result is not None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_nullable_optional_field(self, mock_uow_cls):
        schema_def = self._make_schema_def(
            {"note": {"type": "string", "nullable": True}},
            required=[],  # not required → optional
        )
        mock_schema = MagicMock()
        mock_schema.schema_definition = schema_def

        mock_uow = AsyncMock()
        mock_uow.get_schema_by_name = AsyncMock(return_value=mock_schema)
        mock_uow_cls.return_value = mock_uow

        result = await get_pydantic_class_from_name("NullableSchema")
        assert result is not None
