"""The schema model double and the validation helper shared by the SchemaService suites."""

from datetime import datetime
from unittest.mock import AsyncMock

from src.repositories.schema_repository import SchemaRepository
from src.services.catalog.schemas import SchemaService


def validate_with_instance(data):
    svc = SchemaService(repository=AsyncMock(spec=SchemaRepository))
    return svc._validate_json_fields(data)


# Mock schema model
class MockSchema:
    def __init__(
        self,
        id=1,
        name="test_schema",
        description="Test Description",
        schema_type="data_model",
        schema_definition=None,
        field_descriptions=None,
        keywords=None,
        tools=None,
        example_data=None,
    ):
        self.id = id
        self.name = name
        self.description = description
        self.schema_type = schema_type
        self.schema_definition = schema_definition or {
            "type": "object",
            "properties": {},
        }
        self.field_descriptions = field_descriptions or {}
        self.keywords = keywords or []
        self.tools = tools or []
        self.example_data = example_data
        self.created_at = datetime.utcnow()
        self.updated_at = datetime.utcnow()
