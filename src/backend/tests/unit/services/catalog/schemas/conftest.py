"""Fixtures shared by the SchemaService suites."""

from unittest.mock import AsyncMock

import pytest

from src.repositories.schema_repository import SchemaRepository
from src.services.catalog.schemas import SchemaService

from .support import MockSchema


@pytest.fixture
def mock_repository():
    """Create a mock schema repository."""
    repository = AsyncMock(spec=SchemaRepository)
    return repository


@pytest.fixture
def schema_service(mock_repository):
    """Create a schema service with mock repository."""
    return SchemaService(repository=mock_repository)


@pytest.fixture
def sample_schema_data():
    """Sample schema data for testing."""
    return {
        "name": "test_schema",
        "description": "Test Description",
        "schema_type": "data_model",
        "schema_definition": {
            "type": "object",
            "properties": {"field1": {"type": "string"}},
        },
        "field_descriptions": {"field1": "A test field"},
        "keywords": ["test", "example"],
        "tools": ["tool1", "tool2"],
        "example_data": {"field1": "example value"},
    }


@pytest.fixture
def mock_schema(sample_schema_data):
    """Create a mock schema object."""
    return MockSchema(**sample_schema_data)
