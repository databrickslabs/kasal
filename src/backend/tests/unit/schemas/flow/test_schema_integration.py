"""Flow schemas used together."""

from datetime import datetime
from uuid import uuid4

from src.schemas.flow import (
    Edge,
    FlowCreate,
    FlowInDBBase,
    FlowResponse,
    FlowUpdate,
    Node,
    NodeData,
    Position,
    Style,
)


class TestFlowSchemaIntegration:
    """Integration tests for flow schema interactions."""

    def test_complete_flow_creation_workflow(self):
        """Test complete flow creation workflow."""
        # Create nodes
        start_position = Position(x=100, y=100)
        start_data = NodeData(label="Start", type="start", stateType="initial")
        start_node = Node(
            id="start",
            type="start",
            position=start_position,
            data=start_data,
            width=120.0,
            height=80.0,
        )

        process_position = Position(x=300, y=100)
        process_data = NodeData(
            label="Process Data",
            type="task",
            crewName="data_processing_crew",
            listenTo=["start"],
        )
        process_node = Node(
            id="process",
            type="task",
            position=process_position,
            data=process_data,
            width=150.0,
            height=100.0,
        )

        # Create edges
        start_to_process = Edge(
            source="start",
            target="process",
            id="start_to_process",
            sourceHandle="output",
            targetHandle="input",
        )

        # Create flow
        crew_id = uuid4()
        flow_config = {
            "execution_mode": "sequential",
            "timeout": 3600,
            "retry_policy": {"max_retries": 3, "backoff": "exponential"},
        }

        create_flow = FlowCreate(
            name="Data Processing Flow",
            crew_id=crew_id,
            nodes=[start_node, process_node],
            edges=[start_to_process],
            flow_config=flow_config,
        )

        # Simulate database insertion
        flow_id = uuid4()
        now = datetime.now()
        db_flow = FlowInDBBase(
            **create_flow.model_dump(), id=flow_id, created_at=now, updated_at=now
        )

        # Create response
        flow_response = FlowResponse(
            id=str(flow_id),
            name=db_flow.name,
            crew_id=db_flow.crew_id,
            nodes=db_flow.nodes,
            edges=db_flow.edges,
            flow_config=db_flow.flow_config,
            created_at=now.isoformat(),
            updated_at=now.isoformat(),
        )

        # Verify workflow
        assert create_flow.name == "Data Processing Flow"
        assert len(create_flow.nodes) == 2
        assert len(create_flow.edges) == 1
        assert db_flow.id == flow_id
        assert flow_response.name == create_flow.name
        assert len(flow_response.nodes) == len(create_flow.nodes)

    def test_flow_update_workflow(self):
        """Test flow update workflow."""
        # Original flow
        original_flow = FlowInDBBase(
            name="Original Flow",
            id=uuid4(),
            created_at=datetime.now(),
            updated_at=datetime.now(),
        )

        # Update data
        new_config = {
            "updated": True,
            "version": "2.0",
            "new_features": ["validation", "monitoring"],
        }
        update_data = FlowUpdate(name="Updated Flow", flow_config=new_config)

        # Simulate update
        updated_flow = FlowInDBBase(
            **original_flow.model_dump(exclude={"name", "flow_config", "updated_at"}),
            name=update_data.name,
            flow_config=update_data.flow_config,
            updated_at=datetime.now(),
        )

        # Verify update
        assert updated_flow.name == "Updated Flow"
        assert updated_flow.flow_config == new_config
        assert updated_flow.id == original_flow.id
        assert updated_flow.created_at == original_flow.created_at
        assert updated_flow.updated_at > original_flow.updated_at

    def test_complex_flow_structure(self):
        """Test complex flow with multiple nodes and edges."""
        # Create multiple nodes with different types
        nodes = []
        edges = []

        # Input node
        input_node = Node(
            id="input",
            type="input",
            position=Position(x=0, y=100),
            data=NodeData(label="Input", type="input"),
            style=Style(background="#e8f5e8"),
        )
        nodes.append(input_node)

        # Router node
        router_node = Node(
            id="router",
            type="router",
            position=Position(x=200, y=100),
            data=NodeData(
                label="Router", type="router", routerCondition="data.type == 'batch'"
            ),
            style=Style(background="#fff5e6"),
        )
        nodes.append(router_node)

        # Processing nodes
        batch_node = Node(
            id="batch_processor",
            type="processor",
            position=Position(x=400, y=50),
            data=NodeData(
                label="Batch Processor", type="processor", crewName="batch_crew"
            ),
        )
        nodes.append(batch_node)

        stream_node = Node(
            id="stream_processor",
            type="processor",
            position=Position(x=400, y=150),
            data=NodeData(
                label="Stream Processor", type="processor", crewName="stream_crew"
            ),
        )
        nodes.append(stream_node)

        # Output node
        output_node = Node(
            id="output",
            type="output",
            position=Position(x=600, y=100),
            data=NodeData(label="Output", type="output"),
            style=Style(background="#ffe8e8"),
        )
        nodes.append(output_node)

        # Create edges
        edges.extend(
            [
                Edge(source="input", target="router", id="input_to_router"),
                Edge(source="router", target="batch_processor", id="router_to_batch"),
                Edge(source="router", target="stream_processor", id="router_to_stream"),
                Edge(source="batch_processor", target="output", id="batch_to_output"),
                Edge(source="stream_processor", target="output", id="stream_to_output"),
            ]
        )

        # Create complex flow
        complex_flow = FlowCreate(
            name="Complex Data Processing Flow",
            nodes=nodes,
            edges=edges,
            flow_config={
                "execution_strategy": "conditional_parallel",
                "error_handling": "continue_on_error",
                "monitoring": {
                    "metrics": ["throughput", "latency", "error_rate"],
                    "alerts": ["high_error_rate", "slow_processing"],
                },
            },
        )

        # Verify complex structure
        assert len(complex_flow.nodes) == 5
        assert len(complex_flow.edges) == 5

        # Verify node types
        node_types = [node.data.type for node in complex_flow.nodes]
        assert "input" in node_types
        assert "router" in node_types
        assert "processor" in node_types
        assert "output" in node_types

        # Verify connections
        edge_connections = [(edge.source, edge.target) for edge in complex_flow.edges]
        assert ("input", "router") in edge_connections
        assert ("router", "batch_processor") in edge_connections
        assert ("router", "stream_processor") in edge_connections

    def test_flow_styling_and_positioning(self):
        """Test flow with comprehensive styling and positioning."""
        # Create styled nodes
        styled_nodes = []

        for i in range(3):
            style = Style(
                background=f"#{hex(200 + i * 20)[2:]}f0f0",
                border="2px solid #333",
                borderRadius="12px",
                padding="8px",
                boxShadow="0 4px 8px rgba(0,0,0,0.1)",
            )

            node = Node(
                id=f"styled_node_{i}",
                type="styled",
                position=Position(x=i * 200, y=i * 50),
                data=NodeData(label=f"Styled Node {i}"),
                width=180.0,
                height=90.0,
                style=style,
                selected=i == 1,  # Middle node selected
                dragging=False,
            )
            styled_nodes.append(node)

        # Create flow with styled nodes
        styled_flow = FlowCreate(
            name="Styled Flow",
            nodes=styled_nodes,
            edges=[
                Edge(source="styled_node_0", target="styled_node_1", id="style_edge_1"),
                Edge(source="styled_node_1", target="styled_node_2", id="style_edge_2"),
            ],
        )

        # Verify styling
        assert len(styled_flow.nodes) == 3
        assert all(node.style is not None for node in styled_flow.nodes)
        assert styled_flow.nodes[1].selected is True
        assert all(node.dragging is False for node in styled_flow.nodes)

        # Verify positioning
        positions = [(node.position.x, node.position.y) for node in styled_flow.nodes]
        assert positions == [(0, 0), (200, 50), (400, 100)]
