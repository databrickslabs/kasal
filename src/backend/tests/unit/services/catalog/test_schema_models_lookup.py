"""get_pydantic_class_from_name: building a model class from a stored schema."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.catalog.schema_models import get_pydantic_class_from_name


class TestGetPydanticClassFromName:
    """Test the get_pydantic_class_from_name function"""

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_success(self, mock_uow_class):
        """Test successful class retrieval"""
        # Setup mock schema
        mock_schema = MagicMock()
        mock_schema.schema_definition = {
            "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
            "required": ["name"],
        }

        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = mock_schema

        result = await get_pydantic_class_from_name("TestSchema")

        assert result is not None
        assert result.__name__ == "TestSchema"

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_not_found(self, mock_uow_class):
        """Test when schema is not found"""
        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = None

        result = await get_pydantic_class_from_name("NonExistentSchema")

        assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_with_schema(self, mock_uow_class):
        """Test when SchemaService returns a valid schema"""
        # Setup schema mock
        mock_schema = MagicMock()
        mock_schema.schema_definition = {
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        }

        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = mock_schema

        result = await get_pydantic_class_from_name("TestSchema")

        assert result is not None
        assert result.__name__ == "TestSchema"

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_invalid_schema_definition(
        self, mock_uow_class
    ):
        """Test when schema definition is invalid"""
        # Setup schema with invalid definition
        mock_schema = MagicMock()
        mock_schema.schema_definition = "invalid"

        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = mock_schema

        result = await get_pydantic_class_from_name("TestSchema")

        assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_none_schema_definition(
        self, mock_uow_class
    ):
        """Test when schema definition is None"""
        # Setup schema with None definition
        mock_schema = MagicMock()
        mock_schema.schema_definition = None

        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = mock_schema

        result = await get_pydantic_class_from_name("TestSchema")

        assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_complex_types(self, mock_uow_class):
        """Test schema with complex field types"""
        # Setup schema with complex types
        mock_schema = MagicMock()
        mock_schema.schema_definition = {
            "properties": {
                "numbers": {"type": "array", "items": {"type": "integer"}},
                "data": {"type": "object"},
                "flags": {"type": "array", "items": {"type": "boolean"}},
                "scores": {"type": "array", "items": {"type": "number"}},
                "tags": {"type": "array", "items": {"type": "unknown"}},
                "unknown_field": {"type": "unknown"},
                "nullable_field": {"type": "string", "nullable": True},
            },
            "required": ["numbers"],
        }

        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = mock_schema

        result = await get_pydantic_class_from_name("ComplexSchema")

        assert result is not None
        assert result.__name__ == "ComplexSchema"

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_field_error(self, mock_uow_class):
        """Test when field definition causes an error"""
        # Setup schema with problematic field
        mock_schema = MagicMock()
        mock_schema.schema_definition = {
            "properties": {"problematic_field": {"type": "string"}},
            "required": ["problematic_field"],
        }

        # Setup UoW mock with async context manager
        mock_uow = AsyncMock()
        mock_uow_class.return_value = mock_uow
        mock_uow.get_schema_by_name.return_value = mock_schema

        # Mock create_model to raise an exception
        with patch("src.services.catalog.schema_converter.create_model") as mock_create:
            mock_create.side_effect = Exception("Field error")

            result = await get_pydantic_class_from_name("ProblematicSchema")

            assert result is None

    @pytest.mark.asyncio
    @patch("src.services.catalog.schemas.SchemaService")
    async def test_get_pydantic_class_from_name_general_exception(self, mock_uow_class):
        """Test when a general exception occurs"""
        # Setup UoW mock to raise exception when entering context
        mock_uow_class.return_value.__aenter__.side_effect = Exception("Database error")

        result = await get_pydantic_class_from_name("TestSchema")

        assert result is None
