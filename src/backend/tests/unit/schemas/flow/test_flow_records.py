"""FlowBase, FlowCreate, FlowUpdate and the flow read models."""

from datetime import datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.flow import (
    Edge,
    Flow,
    FlowBase,
    FlowCreate,
    FlowInDBBase,
    FlowResponse,
    FlowUpdate,
    Node,
    NodeData,
    Position,
)


class TestFlowBase:
    """Test cases for FlowBase schema."""

    def test_valid_flow_base_minimal(self):
        """Test FlowBase with minimal required fields."""
        flow = FlowBase(name="Test Flow")
        assert flow.name == "Test Flow"
        assert flow.crew_id is None
        assert flow.nodes == []
        assert flow.edges == []
        assert flow.flow_config is None

    def test_valid_flow_base_complete(self):
        """Test FlowBase with all fields."""
        crew_id = uuid4()
        position = Position(x=100, y=100)
        node_data = NodeData(label="Flow Node")
        node = Node(id="node1", type="default", position=position, data=node_data)
        edge = Edge(source="node1", target="node2", id="edge1")
        config = {"version": "1.0", "description": "Test flow configuration"}

        flow = FlowBase(
            name="Complete Flow",
            crew_id=crew_id,
            nodes=[node],
            edges=[edge],
            flow_config=config,
        )
        assert flow.name == "Complete Flow"
        assert flow.crew_id == crew_id
        assert len(flow.nodes) == 1
        assert len(flow.edges) == 1
        assert flow.flow_config == config

    def test_flow_base_missing_name(self):
        """Test FlowBase validation with missing name."""
        with pytest.raises(ValidationError) as exc_info:
            FlowBase()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "name" in missing_fields

    def test_flow_base_empty_name(self):
        """Test FlowBase with empty name."""
        flow = FlowBase(name="")
        assert flow.name == ""

    def test_flow_base_complex_config(self):
        """Test FlowBase with complex flow configuration."""
        complex_config = {
            "metadata": {
                "version": "2.1",
                "author": "test_user",
                "description": "Complex workflow for data processing",
                "tags": ["data", "processing", "analytics"],
            },
            "execution": {"parallel": True, "max_workers": 4, "timeout": 3600},
            "variables": {
                "input_path": "/data/input",
                "output_path": "/data/output",
                "batch_size": 1000,
            },
        }

        flow = FlowBase(name="Complex Flow", flow_config=complex_config)
        assert flow.flow_config["metadata"]["version"] == "2.1"
        assert flow.flow_config["execution"]["parallel"] is True
        assert flow.flow_config["variables"]["batch_size"] == 1000


class TestFlowCreate:
    """Test cases for FlowCreate schema."""

    def test_flow_create_inheritance(self):
        """Test that FlowCreate inherits from FlowBase."""
        crew_id = uuid4()
        create_data = {
            "name": "Create Flow Test",
            "crew_id": crew_id,
            "flow_config": {"test": True},
        }
        create_flow = FlowCreate(**create_data)

        # Should have all base class attributes
        assert hasattr(create_flow, "name")
        assert hasattr(create_flow, "crew_id")
        assert hasattr(create_flow, "nodes")
        assert hasattr(create_flow, "edges")
        assert hasattr(create_flow, "flow_config")

        # Values should match
        assert create_flow.name == "Create Flow Test"
        assert create_flow.crew_id == crew_id
        assert create_flow.flow_config == {"test": True}

    def test_flow_create_model_config(self):
        """Test FlowCreate model configuration."""
        assert hasattr(FlowCreate, "model_config")
        assert FlowCreate.model_config.get("from_attributes") is True


class TestFlowUpdate:
    """Test cases for FlowUpdate schema."""

    def test_valid_flow_update_minimal(self):
        """Test FlowUpdate with minimal required fields."""
        update = FlowUpdate(name="Updated Flow")
        assert update.name == "Updated Flow"
        assert update.flow_config is None

    def test_valid_flow_update_complete(self):
        """Test FlowUpdate with all fields."""
        config = {"updated": True, "version": "1.1"}
        update = FlowUpdate(name="Completely Updated Flow", flow_config=config)
        assert update.name == "Completely Updated Flow"
        assert update.flow_config == config

    def test_flow_update_missing_name(self):
        """Test FlowUpdate validation with missing name."""
        with pytest.raises(ValidationError) as exc_info:
            FlowUpdate(flow_config={"test": True})

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "name" in missing_fields

    def test_flow_update_model_config(self):
        """Test FlowUpdate model configuration."""
        assert hasattr(FlowUpdate, "model_config")
        assert FlowUpdate.model_config.get("from_attributes") is True


class TestFlowInDBBase:
    """Test cases for FlowInDBBase schema."""

    def test_valid_flow_in_db_base(self):
        """Test FlowInDBBase with valid data."""
        flow_id = uuid4()
        crew_id = uuid4()
        now = datetime.now()

        db_flow = FlowInDBBase(
            name="DB Flow", crew_id=crew_id, id=flow_id, created_at=now, updated_at=now
        )
        assert db_flow.name == "DB Flow"
        assert db_flow.crew_id == crew_id
        assert db_flow.id == flow_id
        assert db_flow.created_at == now
        assert db_flow.updated_at == now

    def test_flow_in_db_base_missing_db_fields(self):
        """Test FlowInDBBase validation with missing database fields."""
        db_fields = ["id", "created_at", "updated_at"]

        for missing_field in db_fields:
            flow_data = {
                "name": "Test Flow",
                "id": uuid4(),
                "created_at": datetime.now(),
                "updated_at": datetime.now(),
            }
            del flow_data[missing_field]

            with pytest.raises(ValidationError) as exc_info:
                FlowInDBBase(**flow_data)

            errors = exc_info.value.errors()
            missing_fields = [
                error["loc"][0] for error in errors if error["type"] == "missing"
            ]
            assert missing_field in missing_fields

    def test_flow_in_db_base_model_config(self):
        """Test FlowInDBBase model configuration."""
        assert hasattr(FlowInDBBase, "model_config")
        assert FlowInDBBase.model_config.get("from_attributes") is True


class TestFlow:
    """Test cases for Flow schema."""

    def test_flow_inheritance(self):
        """Test that Flow inherits from FlowInDBBase."""
        flow_id = uuid4()
        now = datetime.now()

        flow = Flow(name="Inherited Flow", id=flow_id, created_at=now, updated_at=now)

        # Should have all inherited attributes
        assert hasattr(flow, "name")
        assert hasattr(flow, "crew_id")
        assert hasattr(flow, "nodes")
        assert hasattr(flow, "edges")
        assert hasattr(flow, "flow_config")
        assert hasattr(flow, "id")
        assert hasattr(flow, "created_at")
        assert hasattr(flow, "updated_at")

        # Values should be accessible
        assert flow.name == "Inherited Flow"
        assert flow.id == flow_id
        assert flow.created_at == now
        assert flow.updated_at == now


class TestFlowResponse:
    """Test cases for FlowResponse schema."""

    def test_valid_flow_response_minimal(self):
        """Test FlowResponse with minimal required fields."""
        flow_id = uuid4()
        response = FlowResponse(
            id=flow_id,
            name="Response Flow",
            nodes=[],
            edges=[],
            created_at="2023-01-01T12:00:00",
            updated_at="2023-01-01T12:30:00",
        )
        assert response.id == flow_id
        assert response.name == "Response Flow"
        assert response.crew_id is None
        assert response.nodes == []
        assert response.edges == []
        assert response.flow_config == {}  # Default factory
        assert response.created_at == "2023-01-01T12:00:00"
        assert response.updated_at == "2023-01-01T12:30:00"

    def test_valid_flow_response_complete(self):
        """Test FlowResponse with all fields."""
        flow_id = uuid4()
        crew_id = uuid4()
        position = Position(x=50, y=75)
        node_data = NodeData(label="Response Node")
        node = Node(id="resp_node", type="response", position=position, data=node_data)
        edge = Edge(source="resp_node", target="end", id="resp_edge")
        config = {"response_config": True}

        response = FlowResponse(
            id=flow_id,
            name="Complete Response Flow",
            crew_id=crew_id,
            nodes=[node],
            edges=[edge],
            flow_config=config,
            created_at="2023-01-01T10:00:00Z",
            updated_at="2023-01-01T11:00:00Z",
        )
        assert response.id == flow_id
        assert response.name == "Complete Response Flow"
        assert response.crew_id == crew_id
        assert len(response.nodes) == 1
        assert len(response.edges) == 1
        assert response.flow_config == config
        assert response.created_at == "2023-01-01T10:00:00Z"
        assert response.updated_at == "2023-01-01T11:00:00Z"

    def test_flow_response_missing_required_fields(self):
        """Test FlowResponse validation with missing required fields."""
        required_fields = ["id", "name", "nodes", "edges", "created_at", "updated_at"]

        for missing_field in required_fields:
            response_data = {
                "id": uuid4(),
                "name": "Test Response",
                "nodes": [],
                "edges": [],
                "created_at": "2023-01-01T12:00:00",
                "updated_at": "2023-01-01T12:00:00",
            }
            del response_data[missing_field]

            with pytest.raises(ValidationError) as exc_info:
                FlowResponse(**response_data)

            errors = exc_info.value.errors()
            missing_fields = [
                error["loc"][0] for error in errors if error["type"] == "missing"
            ]
            assert missing_field in missing_fields

    def test_flow_response_string_id(self):
        """Test FlowResponse with string ID."""
        response = FlowResponse(
            id="string-flow-id-123",
            name="String ID Flow",
            nodes=[],
            edges=[],
            created_at="2023-01-01T12:00:00",
            updated_at="2023-01-01T12:00:00",
        )
        assert response.id == "string-flow-id-123"

    def test_flow_response_model_config(self):
        """Test FlowResponse model configuration."""
        assert hasattr(FlowResponse, "model_config")
        assert FlowResponse.model_config.get("from_attributes") is True
