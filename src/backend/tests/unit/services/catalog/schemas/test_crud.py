"""SchemaService: reading, creating, updating and deleting schemas."""

from typing import Any, Dict
from unittest.mock import patch

import pytest
from pydantic import Field

from src.core.exceptions import (
    BadRequestError,
    ConflictError,
    KasalError,
    NotFoundError,
)
from src.schemas.schema import (
    SchemaCreate,
    SchemaListResponse,
    SchemaResponse,
    SchemaUpdate,
)
from src.services.catalog.schemas import SchemaService

from .support import MockSchema


class TestSchemaServiceReads:
    """SchemaService: listing and looking up schemas."""

    @pytest.mark.asyncio
    async def test_get_all_schemas_success(self, schema_service, mock_repository):
        """Test successful retrieval of all schemas."""
        # Setup mocks
        schema1 = MockSchema(id=1, name="schema1")
        schema2 = MockSchema(id=2, name="schema2")
        mock_repository.list.return_value = [schema1, schema2]

        # Execute
        result = await schema_service.get_all_schemas()

        # Verify
        assert isinstance(result, SchemaListResponse)
        assert result.count == 2
        assert len(result.schemas) == 2
        mock_repository.list.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_all_schemas_empty(self, schema_service, mock_repository):
        """Test retrieval when no schemas exist."""
        # Setup mocks
        mock_repository.list.return_value = []

        # Execute
        result = await schema_service.get_all_schemas()

        # Verify
        assert isinstance(result, SchemaListResponse)
        assert result.count == 0
        assert len(result.schemas) == 0

    @pytest.mark.asyncio
    async def test_get_schema_by_name_success(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test successful retrieval of schema by name."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema

        # Execute
        result = await schema_service.get_schema_by_name("test_schema")

        # Verify
        assert isinstance(result, SchemaResponse)
        assert result.name == "test_schema"
        mock_repository.find_by_name.assert_called_once_with("test_schema")

    @pytest.mark.asyncio
    async def test_get_schema_by_name_not_found(self, schema_service, mock_repository):
        """Test schema retrieval when schema not found."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None

        # Execute and verify exception
        with pytest.raises(NotFoundError) as exc_info:
            await schema_service.get_schema_by_name("nonexistent_schema")

        assert exc_info.value.status_code == 404
        assert "not found" in exc_info.value.detail
        mock_repository.find_by_name.assert_called_once_with("nonexistent_schema")

    @pytest.mark.asyncio
    async def test_get_schemas_by_type_success(self, schema_service, mock_repository):
        """Test successful retrieval of schemas by type."""
        # Setup mocks
        schema1 = MockSchema(id=1, name="schema1", schema_type="data_model")
        schema2 = MockSchema(id=2, name="schema2", schema_type="data_model")
        mock_repository.find_by_type.return_value = [schema1, schema2]

        # Execute
        result = await schema_service.get_schemas_by_type("data_model")

        # Verify
        assert isinstance(result, SchemaListResponse)
        assert result.count == 2
        assert len(result.schemas) == 2
        mock_repository.find_by_type.assert_called_once_with("data_model")


class TestSchemaServiceCreate:
    """SchemaService.create_schema."""

    @pytest.mark.asyncio
    async def test_create_schema_success(
        self, schema_service, mock_repository, sample_schema_data, mock_schema
    ):
        """Test successful schema creation."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None  # No existing schema
        mock_repository.create.return_value = mock_schema

        # Create schema data
        schema_create = SchemaCreate(**sample_schema_data)

        # Execute
        result = await schema_service.create_schema(schema_create)

        # Verify
        assert isinstance(result, SchemaResponse)
        assert result.name == "test_schema"
        mock_repository.find_by_name.assert_called_once_with("test_schema")
        mock_repository.create.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_schema_duplicate_name(
        self, schema_service, mock_repository, sample_schema_data, mock_schema
    ):
        """Test schema creation with duplicate name."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema  # Existing schema

        # Create schema data
        schema_create = SchemaCreate(**sample_schema_data)

        # Execute and verify exception
        with pytest.raises(ConflictError) as exc_info:
            await schema_service.create_schema(schema_create)

        assert exc_info.value.status_code == 409
        assert "already exists" in exc_info.value.detail
        mock_repository.find_by_name.assert_called_once_with("test_schema")

    @pytest.mark.asyncio
    async def test_create_schema_with_legacy_json(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test schema creation with legacy schema_json field."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None
        mock_repository.create.return_value = mock_schema

        # Create schema data with legacy field
        schema_data = {
            "name": "test_schema",
            "description": "Test Description",
            "schema_type": "data_model",
            "schema_definition": {"type": "object"},
            "legacy_schema_json": {"type": "object", "properties": {}},
        }
        schema_create = SchemaCreate(**schema_data)

        # Execute
        result = await schema_service.create_schema(schema_create)

        # Verify
        assert isinstance(result, SchemaResponse)
        mock_repository.create.assert_called_once()
        # Verify legacy_schema_json was removed from the call
        create_call_args = mock_repository.create.call_args[0][0]
        assert "legacy_schema_json" not in create_call_args

    @pytest.mark.asyncio
    @patch.object(SchemaService, "_validate_json_fields")
    async def test_create_schema_json_validation_error(
        self, mock_validate, schema_service, mock_repository
    ):
        """Test schema creation with JSON validation error."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None

        # Mock validation to raise ValueError
        mock_validate.side_effect = ValueError(
            "Schema definition contains invalid JSON"
        )

        # Create valid schema data (Pydantic will validate it)
        schema_data = {
            "name": "test_schema",
            "description": "Test Description",
            "schema_type": "data_model",
            "schema_definition": {"type": "object"},
        }
        schema_create = SchemaCreate(**schema_data)

        # Execute and verify exception
        with pytest.raises(BadRequestError) as exc_info:
            await schema_service.create_schema(schema_create)

        assert exc_info.value.status_code == 400
        assert "Invalid JSON format" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_create_schema_repository_error(
        self, schema_service, mock_repository, sample_schema_data
    ):
        """Test schema creation with repository error."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None
        mock_repository.create.side_effect = Exception("Database error")

        # Create schema data
        schema_create = SchemaCreate(**sample_schema_data)

        # Execute and verify exception
        with pytest.raises(KasalError) as exc_info:
            await schema_service.create_schema(schema_create)

        assert exc_info.value.status_code == 500
        assert "Error creating schema" in exc_info.value.detail


class TestSchemaServiceUpdateDelete:
    """SchemaService: update_schema and delete_schema."""

    @pytest.mark.asyncio
    async def test_update_schema_success(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test successful schema update."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema

        updated_schema = MockSchema(
            id=1, name="test_schema", description="Updated Description"
        )
        mock_repository.update.return_value = updated_schema

        # Create update data
        schema_update = SchemaUpdate(description="Updated Description")

        # Execute
        result = await schema_service.update_schema("test_schema", schema_update)

        # Verify
        assert isinstance(result, SchemaResponse)
        assert result.description == "Updated Description"
        mock_repository.find_by_name.assert_called_once_with("test_schema")
        mock_repository.update.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_schema_not_found(self, schema_service, mock_repository):
        """Test schema update when schema not found."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None

        # Create update data
        schema_update = SchemaUpdate(description="Updated Description")

        # Execute and verify exception
        with pytest.raises(NotFoundError) as exc_info:
            await schema_service.update_schema("nonexistent_schema", schema_update)

        assert exc_info.value.status_code == 404
        assert "not found" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_update_schema_with_schema_json_mapping(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test schema update with schema_json to schema_definition mapping."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema
        mock_repository.update.return_value = mock_schema

        # Create a custom update class to simulate schema_json field
        class TestSchemaUpdate(SchemaUpdate):
            test_schema_json: Dict[str, Any] = Field(None, alias="schema_json")

        # Create update data with schema_json but no schema_definition
        update_data = {
            "description": "Updated Description",
            "schema_json": {
                "type": "object",
                "properties": {"new_field": {"type": "string"}},
            },
        }
        schema_update = TestSchemaUpdate(**update_data)

        # Execute
        result = await schema_service.update_schema("test_schema", schema_update)

        # Verify
        assert isinstance(result, SchemaResponse)
        mock_repository.update.assert_called_once()
        # Verify schema_json was mapped to schema_definition
        update_call_args = mock_repository.update.call_args[0][1]
        assert "schema_definition" in update_call_args
        assert "schema_json" not in update_call_args

    @pytest.mark.asyncio
    async def test_update_schema_with_legacy_json_removal(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test schema update with legacy_schema_json field removal."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema
        mock_repository.update.return_value = mock_schema

        # Create update data with legacy field
        update_data = {
            "description": "Updated Description",
            "legacy_schema_json": {"type": "object"},
        }
        schema_update = SchemaUpdate(**update_data)

        # Execute
        result = await schema_service.update_schema("test_schema", schema_update)

        # Verify
        assert isinstance(result, SchemaResponse)
        mock_repository.update.assert_called_once()
        # Verify legacy_schema_json was removed
        update_call_args = mock_repository.update.call_args[0][1]
        assert "legacy_schema_json" not in update_call_args

    @pytest.mark.asyncio
    @patch.object(SchemaService, "_validate_json_fields")
    async def test_update_schema_json_validation_error(
        self, mock_validate, schema_service, mock_repository, mock_schema
    ):
        """Test schema update with JSON validation error."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema

        # Mock validation to raise ValueError
        mock_validate.side_effect = ValueError(
            "Schema definition contains invalid JSON"
        )

        # Create valid update data (Pydantic will validate it)
        update_data = {
            "description": "Updated Description",
            "schema_definition": {"type": "object"},
        }
        schema_update = SchemaUpdate(**update_data)

        # Execute and verify exception
        with pytest.raises(BadRequestError) as exc_info:
            await schema_service.update_schema("test_schema", schema_update)

        assert exc_info.value.status_code == 400
        assert "Invalid JSON format" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_update_schema_repository_error(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test schema update with repository error."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema
        mock_repository.update.side_effect = Exception("Database error")

        # Create update data
        schema_update = SchemaUpdate(description="Updated Description")

        # Execute and verify exception
        with pytest.raises(KasalError) as exc_info:
            await schema_service.update_schema("test_schema", schema_update)

        assert exc_info.value.status_code == 500
        assert "Error updating schema" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_delete_schema_success(
        self, schema_service, mock_repository, mock_schema
    ):
        """Test successful schema deletion."""
        # Setup mocks
        mock_repository.find_by_name.return_value = mock_schema

        # Execute
        result = await schema_service.delete_schema("test_schema")

        # Verify
        assert result is True
        mock_repository.find_by_name.assert_called_once_with("test_schema")
        mock_repository.delete.assert_called_once_with(1)

    @pytest.mark.asyncio
    async def test_delete_schema_not_found(self, schema_service, mock_repository):
        """Test schema deletion when schema not found."""
        # Setup mocks
        mock_repository.find_by_name.return_value = None

        # Execute and verify exception
        with pytest.raises(NotFoundError) as exc_info:
            await schema_service.delete_schema("nonexistent_schema")

        assert exc_info.value.status_code == 404
        assert "not found" in exc_info.value.detail
        mock_repository.find_by_name.assert_called_once_with("nonexistent_schema")
