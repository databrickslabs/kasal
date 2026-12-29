"""Flow canvas schemas: Position, Style, NodeData, Node and Edge."""

import pytest
from pydantic import ValidationError

from src.schemas.flow import Edge, Node, NodeData, Position, Style


class TestPosition:
    """Test cases for Position schema."""

    def test_valid_position(self):
        """Test Position with valid coordinates."""
        position_data = {"x": 100.5, "y": 200.75}
        position = Position(**position_data)
        assert position.x == 100.5
        assert position.y == 200.75

    def test_position_missing_coordinates(self):
        """Test Position validation with missing coordinates."""
        # Missing x coordinate
        with pytest.raises(ValidationError) as exc_info:
            Position(y=100)
        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "x" in missing_fields

        # Missing y coordinate
        with pytest.raises(ValidationError) as exc_info:
            Position(x=100)
        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "y" in missing_fields

    def test_position_negative_coordinates(self):
        """Test Position with negative coordinates."""
        position = Position(x=-50, y=-100)
        assert position.x == -50
        assert position.y == -100

    def test_position_zero_coordinates(self):
        """Test Position with zero coordinates."""
        position = Position(x=0, y=0)
        assert position.x == 0
        assert position.y == 0

    def test_position_large_coordinates(self):
        """Test Position with large coordinates."""
        position = Position(x=9999.99, y=10000.01)
        assert position.x == 9999.99
        assert position.y == 10000.01


class TestStyle:
    """Test cases for Style schema."""

    def test_valid_style_minimal(self):
        """Test Style with no styling properties."""
        style = Style()
        assert style.background is None
        assert style.border is None
        assert style.borderRadius is None
        assert style.padding is None
        assert style.boxShadow is None

    def test_valid_style_complete(self):
        """Test Style with all styling properties."""
        style_data = {
            "background": "#ffffff",
            "border": "2px solid #000000",
            "borderRadius": "8px",
            "padding": "10px",
            "boxShadow": "0 2px 4px rgba(0,0,0,0.1)",
        }
        style = Style(**style_data)
        assert style.background == "#ffffff"
        assert style.border == "2px solid #000000"
        assert style.borderRadius == "8px"
        assert style.padding == "10px"
        assert style.boxShadow == "0 2px 4px rgba(0,0,0,0.1)"

    def test_style_partial_styling(self):
        """Test Style with partial styling properties."""
        style_data = {"background": "#f0f0f0", "borderRadius": "4px"}
        style = Style(**style_data)
        assert style.background == "#f0f0f0"
        assert style.border is None
        assert style.borderRadius == "4px"
        assert style.padding is None
        assert style.boxShadow is None

    def test_style_css_values(self):
        """Test Style with various CSS values."""
        css_styles = [
            {"background": "linear-gradient(45deg, #ff0000, #00ff00)"},
            {"border": "1px dashed red"},
            {"borderRadius": "50%"},
            {"padding": "5px 10px 15px 20px"},
            {"boxShadow": "inset 0 1px 2px rgba(255,255,255,0.5)"},
        ]

        for css_style in css_styles:
            style = Style(**css_style)
            key, value = list(css_style.items())[0]
            assert getattr(style, key) == value


class TestNodeData:
    """Test cases for NodeData schema."""

    def test_valid_node_data_minimal(self):
        """Test NodeData with minimal required fields."""
        node_data = {"label": "Start Node"}
        data = NodeData(**node_data)
        assert data.label == "Start Node"
        assert data.crewName is None
        assert data.type is None
        assert data.decorator is None
        assert data.listenTo is None
        assert data.routerCondition is None
        assert data.stateType is None
        assert data.stateDefinition is None
        assert data.listener is None

    def test_valid_node_data_complete(self):
        """Test NodeData with all fields."""
        listener_data = {
            "event": "task_completed",
            "handler": "process_completion",
            "config": {"timeout": 30},
        }

        node_data = {
            "label": "Data Processing Node",
            "crewName": "data_analysis_crew",
            "type": "task",
            "decorator": "@task_decorator",
            "listenTo": ["node1", "node2"],
            "routerCondition": "input.status == 'ready'",
            "stateType": "processing",
            "stateDefinition": "{'status': 'active', 'progress': 0}",
            "listener": listener_data,
        }
        data = NodeData(**node_data)
        assert data.label == "Data Processing Node"
        assert data.crewName == "data_analysis_crew"
        assert data.type == "task"
        assert data.decorator == "@task_decorator"
        assert data.listenTo == ["node1", "node2"]
        assert data.routerCondition == "input.status == 'ready'"
        assert data.stateType == "processing"
        assert data.stateDefinition == "{'status': 'active', 'progress': 0}"
        assert data.listener == listener_data

    def test_node_data_missing_label(self):
        """Test NodeData validation with missing label."""
        with pytest.raises(ValidationError) as exc_info:
            NodeData(type="task")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "label" in missing_fields

    def test_node_data_empty_label(self):
        """Test NodeData with empty label."""
        data = NodeData(label="")
        assert data.label == ""

    def test_node_data_listen_to_empty_list(self):
        """Test NodeData with empty listenTo list."""
        data = NodeData(label="Test Node", listenTo=[])
        assert data.listenTo == []

    def test_node_data_complex_listener(self):
        """Test NodeData with complex listener configuration."""
        complex_listener = {
            "events": ["start", "complete", "error"],
            "handlers": {
                "start": "on_start_handler",
                "complete": "on_complete_handler",
                "error": "on_error_handler",
            },
            "config": {"retry_count": 3, "timeout": 60, "async": True},
        }

        data = NodeData(label="Complex Node", listener=complex_listener)
        assert data.listener["events"] == ["start", "complete", "error"]
        assert data.listener["config"]["retry_count"] == 3


class TestNode:
    """Test cases for Node schema."""

    def test_valid_node_minimal(self):
        """Test Node with minimal required fields."""
        position = Position(x=100, y=200)
        node_data = NodeData(label="Test Node")

        node = Node(id="node_1", type="default", position=position, data=node_data)
        assert node.id == "node_1"
        assert node.type == "default"
        assert node.position.x == 100
        assert node.position.y == 200
        assert node.data.label == "Test Node"
        assert node.width is None
        assert node.height is None
        assert node.selected is None
        assert node.positionAbsolute is None
        assert node.dragging is None
        assert node.style is None

    def test_valid_node_complete(self):
        """Test Node with all fields."""
        position = Position(x=150, y=250)
        absolute_position = Position(x=160, y=260)
        node_data = NodeData(label="Complete Node", type="task", crewName="test_crew")
        style = Style(background="#ffffff", border="1px solid #ccc")

        node = Node(
            id="complete_node",
            type="custom",
            position=position,
            data=node_data,
            width=200.0,
            height=100.0,
            selected=True,
            positionAbsolute=absolute_position,
            dragging=False,
            style=style,
        )
        assert node.id == "complete_node"
        assert node.type == "custom"
        assert node.width == 200.0
        assert node.height == 100.0
        assert node.selected is True
        assert node.positionAbsolute.x == 160
        assert node.dragging is False
        assert node.style.background == "#ffffff"

    def test_node_missing_required_fields(self):
        """Test Node validation with missing required fields."""
        required_fields = ["id", "type", "position", "data"]

        for missing_field in required_fields:
            node_data_dict = {
                "id": "test_node",
                "type": "default",
                "position": Position(x=0, y=0),
                "data": NodeData(label="Test"),
            }
            del node_data_dict[missing_field]

            with pytest.raises(ValidationError) as exc_info:
                Node(**node_data_dict)

            errors = exc_info.value.errors()
            missing_fields = [
                error["loc"][0] for error in errors if error["type"] == "missing"
            ]
            assert missing_field in missing_fields

    def test_node_dimensions(self):
        """Test Node with various dimensions."""
        position = Position(x=0, y=0)
        node_data = NodeData(label="Dimension Test")

        # Zero dimensions
        node_zero = Node(
            id="zero_node",
            type="default",
            position=position,
            data=node_data,
            width=0.0,
            height=0.0,
        )
        assert node_zero.width == 0.0
        assert node_zero.height == 0.0

        # Large dimensions
        node_large = Node(
            id="large_node",
            type="default",
            position=position,
            data=node_data,
            width=1000.5,
            height=800.25,
        )
        assert node_large.width == 1000.5
        assert node_large.height == 800.25


class TestEdge:
    """Test cases for Edge schema."""

    def test_valid_edge_minimal(self):
        """Test Edge with minimal required fields."""
        edge = Edge(source="node1", target="node2", id="edge1")
        assert edge.source == "node1"
        assert edge.target == "node2"
        assert edge.id == "edge1"
        assert edge.sourceHandle is None
        assert edge.targetHandle is None

    def test_valid_edge_complete(self):
        """Test Edge with all fields."""
        edge = Edge(
            source="start_node",
            target="end_node",
            id="connection_edge",
            sourceHandle="output",
            targetHandle="input",
        )
        assert edge.source == "start_node"
        assert edge.target == "end_node"
        assert edge.id == "connection_edge"
        assert edge.sourceHandle == "output"
        assert edge.targetHandle == "input"

    def test_edge_missing_required_fields(self):
        """Test Edge validation with missing required fields."""
        required_fields = ["source", "target", "id"]

        for missing_field in required_fields:
            edge_data = {"source": "node1", "target": "node2", "id": "edge1"}
            del edge_data[missing_field]

            with pytest.raises(ValidationError) as exc_info:
                Edge(**edge_data)

            errors = exc_info.value.errors()
            missing_fields = [
                error["loc"][0] for error in errors if error["type"] == "missing"
            ]
            assert missing_field in missing_fields

    def test_edge_same_source_target(self):
        """Test Edge with same source and target (self-loop)."""
        edge = Edge(source="node1", target="node1", id="self_loop")
        assert edge.source == edge.target == "node1"

    def test_edge_various_handles(self):
        """Test Edge with various handle configurations."""
        handle_configs = [
            {"sourceHandle": "out1", "targetHandle": "in1"},
            {"sourceHandle": "output_port", "targetHandle": "input_port"},
            {"sourceHandle": "default", "targetHandle": "default"},
            {"sourceHandle": None, "targetHandle": "input"},
            {"sourceHandle": "output", "targetHandle": None},
        ]

        for i, handles in enumerate(handle_configs):
            edge = Edge(
                source=f"source_{i}", target=f"target_{i}", id=f"edge_{i}", **handles
            )
            assert edge.sourceHandle == handles["sourceHandle"]
            assert edge.targetHandle == handles["targetHandle"]
