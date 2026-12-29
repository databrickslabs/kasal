"""CrewBase, CrewCreate, CrewUpdate and the crew read models."""

from datetime import datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.schemas.crew import (
    Crew,
    CrewBase,
    CrewCreate,
    CrewInDBBase,
    CrewResponse,
    CrewUpdate,
    Edge,
    Node,
    NodeData,
    Position,
)


class TestCrewBase:
    """Test cases for CrewBase schema."""

    def test_valid_crew_base_minimal(self):
        """Test CrewBase with minimal required fields."""
        crew = CrewBase(name="Test Crew")
        assert crew.name == "Test Crew"
        assert crew.agent_ids == []
        assert crew.task_ids == []
        assert crew.nodes == []
        assert crew.edges == []

    def test_valid_crew_base_full(self):
        """Test CrewBase with all fields."""
        position = Position(x=100, y=200)
        node_data = NodeData(label="Agent Node")
        node = Node(id="node-1", type="agent", position=position, data=node_data)
        edge = Edge(source="node-1", target="node-2", id="edge-1")

        crew = CrewBase(
            name="Full Crew",
            agent_ids=["agent-1", "agent-2"],
            task_ids=["task-1", "task-2"],
            nodes=[node],
            edges=[edge],
        )
        assert crew.name == "Full Crew"
        assert crew.agent_ids == ["agent-1", "agent-2"]
        assert crew.task_ids == ["task-1", "task-2"]
        assert len(crew.nodes) == 1
        assert len(crew.edges) == 1
        assert crew.nodes[0].id == "node-1"
        assert crew.edges[0].id == "edge-1"

    def test_crew_base_missing_name(self):
        """Test CrewBase validation with missing name."""
        with pytest.raises(ValidationError) as exc_info:
            CrewBase()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "name" in missing_fields


class TestCrewCreate:
    """Test cases for CrewCreate schema."""

    def test_crew_create_inheritance(self):
        """Test that CrewCreate inherits from CrewBase."""
        crew = CrewCreate(name="Test Crew")
        assert crew.name == "Test Crew"
        assert crew.agent_ids == []
        assert crew.task_ids == []
        assert crew.nodes == []
        assert crew.edges == []

        # Should have all base class attributes
        assert hasattr(crew, "name")
        assert hasattr(crew, "agent_ids")
        assert hasattr(crew, "task_ids")
        assert hasattr(crew, "nodes")
        assert hasattr(crew, "edges")


class TestCrewUpdate:
    """Test cases for CrewUpdate schema."""

    def test_crew_update_all_optional(self):
        """Test that all CrewUpdate fields are optional."""
        update = CrewUpdate()
        assert update.name is None
        assert update.agent_ids is None
        assert update.task_ids is None
        assert update.nodes is None
        assert update.edges is None

    def test_crew_update_partial(self):
        """Test CrewUpdate with partial fields."""
        update = CrewUpdate(name="Updated Crew", agent_ids=["agent-1"])
        assert update.name == "Updated Crew"
        assert update.agent_ids == ["agent-1"]
        assert update.task_ids is None
        assert update.nodes is None
        assert update.edges is None

    def test_crew_update_full(self):
        """Test CrewUpdate with all fields."""
        position = Position(x=100, y=200)
        node_data = NodeData(label="Updated Node")
        node = Node(id="node-1", type="agent", position=position, data=node_data)
        edge = Edge(source="node-1", target="node-2", id="edge-1")

        update = CrewUpdate(
            name="Updated Crew",
            agent_ids=["agent-1", "agent-2"],
            task_ids=["task-1"],
            nodes=[node],
            edges=[edge],
        )
        assert update.name == "Updated Crew"
        assert update.agent_ids == ["agent-1", "agent-2"]
        assert update.task_ids == ["task-1"]
        assert len(update.nodes) == 1
        assert len(update.edges) == 1


class TestCrewInDBBase:
    """Test cases for CrewInDBBase schema."""

    def test_valid_crew_in_db_base(self):
        """Test CrewInDBBase with all required fields."""
        crew_id = uuid4()
        now = datetime.now()

        crew = CrewInDBBase(name="DB Crew", id=crew_id, created_at=now, updated_at=now)
        assert crew.name == "DB Crew"
        assert crew.id == crew_id
        assert crew.created_at == now
        assert crew.updated_at == now
        assert crew.agent_ids == []
        assert crew.task_ids == []
        assert crew.nodes == []
        assert crew.edges == []

    def test_crew_in_db_base_config(self):
        """Test CrewInDBBase model configuration."""
        assert hasattr(CrewInDBBase, "model_config")
        assert CrewInDBBase.model_config["from_attributes"] is True

    def test_crew_in_db_base_missing_fields(self):
        """Test CrewInDBBase validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            CrewInDBBase(name="Test Crew")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "id" in missing_fields
        assert "created_at" in missing_fields
        assert "updated_at" in missing_fields


class TestCrew:
    """Test cases for Crew schema."""

    def test_crew_inheritance(self):
        """Test that Crew inherits from CrewInDBBase."""
        crew_id = uuid4()
        now = datetime.now()

        crew = Crew(name="Test Crew", id=crew_id, created_at=now, updated_at=now)
        assert crew.name == "Test Crew"
        assert crew.id == crew_id
        assert crew.created_at == now
        assert crew.updated_at == now

        # Should have all base class attributes
        assert hasattr(crew, "name")
        assert hasattr(crew, "id")
        assert hasattr(crew, "created_at")
        assert hasattr(crew, "updated_at")
        assert hasattr(crew, "agent_ids")
        assert hasattr(crew, "task_ids")
        assert hasattr(crew, "nodes")
        assert hasattr(crew, "edges")


class TestCrewResponse:
    """Test cases for CrewResponse schema."""

    def test_valid_crew_response(self):
        """Test CrewResponse with all required fields."""
        crew_id = uuid4()

        response = CrewResponse(
            id=crew_id,
            name="Response Crew",
            agent_ids=["agent-1"],
            task_ids=["task-1"],
            nodes=[],
            edges=[],
            created_at="2023-01-01T12:00:00Z",
            updated_at="2023-01-01T12:00:00Z",
        )
        assert response.id == crew_id
        assert response.name == "Response Crew"
        assert response.agent_ids == ["agent-1"]
        assert response.task_ids == ["task-1"]
        assert response.nodes == []
        assert response.edges == []
        assert response.created_at == "2023-01-01T12:00:00Z"
        assert response.updated_at == "2023-01-01T12:00:00Z"

    def test_crew_response_config(self):
        """Test CrewResponse model configuration."""
        assert hasattr(CrewResponse, "model_config")
        assert CrewResponse.model_config["from_attributes"] is True

    def test_crew_response_missing_fields(self):
        """Test CrewResponse validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            CrewResponse(name="Test Crew")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "id" in missing_fields
        assert "agent_ids" in missing_fields
        assert "task_ids" in missing_fields
        assert "nodes" in missing_fields
        assert "edges" in missing_fields
        assert "created_at" in missing_fields
        assert "updated_at" in missing_fields
