"""Crew canvas schemas: Position, Style, nodes, edges and a node's task config."""

import pytest
from pydantic import ValidationError

from src.schemas.crew import (
    Edge,
    LLMGuardrailConfig,
    Node,
    NodeData,
    Position,
    Style,
    TaskConfig,
)


class TestPosition:
    """Test cases for Position schema."""

    def test_valid_position(self):
        """Test valid Position creation."""
        position_data = {"x": 100.5, "y": 200.0}
        position = Position(**position_data)
        assert position.x == 100.5
        assert position.y == 200.0

    def test_position_negative_coordinates(self):
        """Test Position with negative coordinates."""
        position_data = {"x": -50.0, "y": -100.0}
        position = Position(**position_data)
        assert position.x == -50.0
        assert position.y == -100.0

    def test_position_zero_coordinates(self):
        """Test Position with zero coordinates."""
        position_data = {"x": 0.0, "y": 0.0}
        position = Position(**position_data)
        assert position.x == 0.0
        assert position.y == 0.0

    def test_position_missing_fields(self):
        """Test Position validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            Position(x=100.0)

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "y" in missing_fields

        with pytest.raises(ValidationError) as exc_info:
            Position(y=100.0)

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "x" in missing_fields

    def test_position_integer_coordinates(self):
        """Test Position with integer coordinates."""
        position_data = {"x": 100, "y": 200}
        position = Position(**position_data)
        assert position.x == 100.0
        assert position.y == 200.0
        assert isinstance(position.x, float)
        assert isinstance(position.y, float)


class TestStyle:
    """Test cases for Style schema."""

    def test_valid_style_empty(self):
        """Test valid Style creation with no styling."""
        style = Style()
        assert style.background is None
        assert style.border is None
        assert style.borderRadius is None
        assert style.padding is None
        assert style.boxShadow is None

    def test_valid_style_full(self):
        """Test valid Style creation with all fields."""
        style_data = {
            "background": "#ffffff",
            "border": "1px solid #ccc",
            "borderRadius": "8px",
            "padding": "16px",
            "boxShadow": "0 2px 4px rgba(0,0,0,0.1)",
        }
        style = Style(**style_data)
        assert style.background == "#ffffff"
        assert style.border == "1px solid #ccc"
        assert style.borderRadius == "8px"
        assert style.padding == "16px"
        assert style.boxShadow == "0 2px 4px rgba(0,0,0,0.1)"

    def test_style_partial_fields(self):
        """Test Style with partial fields."""
        style_data = {"background": "#f0f0f0", "borderRadius": "4px"}
        style = Style(**style_data)
        assert style.background == "#f0f0f0"
        assert style.borderRadius == "4px"
        assert style.border is None
        assert style.padding is None
        assert style.boxShadow is None


class TestLLMGuardrailConfig:
    """Test cases for LLMGuardrailConfig schema."""

    def test_valid_llm_guardrail_config(self):
        """Test valid LLMGuardrailConfig creation."""
        config_data = {"description": "Validate output format and accuracy"}
        config = LLMGuardrailConfig(**config_data)
        assert config.description == "Validate output format and accuracy"
        # llm_model now defaults to None — the guardrail uses the run's model
        # (the chat-input selection), resolved server-side at execution.
        assert config.llm_model is None

    def test_llm_guardrail_config_with_custom_model(self):
        """Test LLMGuardrailConfig with custom LLM model."""
        config_data = {
            "description": "Check for factual accuracy",
            "llm_model": "gpt-4",
        }
        config = LLMGuardrailConfig(**config_data)
        assert config.description == "Check for factual accuracy"
        assert config.llm_model == "gpt-4"

    def test_llm_guardrail_config_missing_description(self):
        """Test LLMGuardrailConfig validation with missing description."""
        with pytest.raises(ValidationError) as exc_info:
            LLMGuardrailConfig()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "description" in missing_fields

    def test_llm_guardrail_config_null_model(self):
        """Test LLMGuardrailConfig with null model uses default."""
        config_data = {"description": "Validate task output", "llm_model": None}
        config = LLMGuardrailConfig(**config_data)
        assert config.description == "Validate task output"
        # When None is explicitly passed, it should remain None (not default)
        assert config.llm_model is None

    def test_llm_guardrail_config_serialization(self):
        """Test LLMGuardrailConfig serialization."""
        config = LLMGuardrailConfig(description="Ensure output meets quality standards")
        config_dict = config.model_dump()
        assert config_dict["description"] == "Ensure output meets quality standards"
        assert config_dict["llm_model"] is None


class TestTaskConfig:
    """Test cases for TaskConfig schema."""

    def test_valid_task_config_defaults(self):
        """Test TaskConfig with default values."""
        config = TaskConfig()
        assert config.cache_response is False
        assert config.cache_ttl == 3600
        assert config.retry_on_fail is False
        assert config.max_retries == 3
        assert config.timeout is None
        assert config.priority == 1
        assert config.error_handling == "default"
        assert config.output_file is None
        assert config.output_json is None
        assert config.output_pydantic is None
        assert config.validation_function is None
        assert config.callback_function is None
        assert config.human_input is False
        assert config.markdown is False
        assert config.llm_guardrail is None  # Default is None

    def test_valid_task_config_full(self):
        """Test TaskConfig with all fields specified."""
        config_data = {
            "cache_response": True,
            "cache_ttl": 7200,
            "retry_on_fail": True,
            "max_retries": 5,
            "timeout": 300,
            "priority": 2,
            "error_handling": "custom",
            "output_file": "output.txt",
            "output_json": "result.json",
            "output_pydantic": "MyModel",
            "validation_function": "validate_output",
            "callback_function": "on_complete",
            "human_input": True,
            "markdown": True,
        }
        config = TaskConfig(**config_data)
        assert config.cache_response is True
        assert config.cache_ttl == 7200
        assert config.retry_on_fail is True
        assert config.max_retries == 5
        assert config.timeout == 300
        assert config.priority == 2
        assert config.error_handling == "custom"
        assert config.output_file == "output.txt"
        assert config.output_json == "result.json"
        assert config.output_pydantic == "MyModel"
        assert config.validation_function == "validate_output"
        assert config.callback_function == "on_complete"
        assert config.human_input is True
        assert config.markdown is True

    def test_task_config_with_llm_guardrail(self):
        """Test TaskConfig with llm_guardrail field."""
        guardrail = LLMGuardrailConfig(
            description="Validate task output for accuracy",
            llm_model="databricks-claude-sonnet-4-5",
        )
        config = TaskConfig(cache_response=True, llm_guardrail=guardrail)
        assert config.llm_guardrail is not None
        assert config.llm_guardrail.description == "Validate task output for accuracy"
        assert config.llm_guardrail.llm_model == "databricks-claude-sonnet-4-5"

    def test_task_config_llm_guardrail_null_explicit(self):
        """Test TaskConfig with explicitly null llm_guardrail (disabled)."""
        config = TaskConfig(llm_guardrail=None)
        assert config.llm_guardrail is None


class TestNodeData:
    """Test cases for NodeData schema."""

    def test_valid_node_data_minimal(self):
        """Test NodeData with minimal required fields."""
        node_data = {"label": "Test Node"}
        data = NodeData(**node_data)
        assert data.label == "Test Node"
        assert data.role is None
        assert data.goal is None
        assert data.backstory is None
        assert data.tools == []
        assert data.agentId is None
        assert data.taskId is None
        assert data.memory is True
        assert data.context == []
        assert data.async_execution is False
        assert data.markdown is False
        assert data.llm_guardrail is None  # Default is None

    def test_valid_node_data_agent(self):
        """Test NodeData for an agent node."""
        node_data = {
            "label": "Data Analyst",
            "role": "analyst",
            "goal": "Analyze data effectively",
            "backstory": "Expert in data analysis",
            "tools": ["pandas", "numpy"],
            "agentId": "agent-123",
            "llm": "gpt-4",
            "max_iter": 10,
            "verbose": True,
            "allow_delegation": False,
            "cache": True,
            "memory": True,
        }
        data = NodeData(**node_data)
        assert data.label == "Data Analyst"
        assert data.role == "analyst"
        assert data.goal == "Analyze data effectively"
        assert data.backstory == "Expert in data analysis"
        assert data.tools == ["pandas", "numpy"]
        assert data.agentId == "agent-123"
        assert data.llm == "gpt-4"
        assert data.max_iter == 10
        assert data.verbose is True
        assert data.allow_delegation is False
        assert data.cache is True
        assert data.memory is True

    def test_valid_node_data_task(self):
        """Test NodeData for a task node."""
        task_config = TaskConfig(priority=2, human_input=True)
        node_data = {
            "label": "Analysis Task",
            "type": "task",
            "description": "Perform data analysis",
            "expected_output": "Analysis report",
            "taskId": "task-456",
            "config": task_config,
            "context": ["task-123"],
            "async_execution": True,
            "markdown": True,
        }
        data = NodeData(**node_data)
        assert data.label == "Analysis Task"
        assert data.type == "task"
        assert data.description == "Perform data analysis"
        assert data.expected_output == "Analysis report"
        assert data.taskId == "task-456"
        assert isinstance(data.config, TaskConfig)
        assert data.config.priority == 2
        assert data.context == ["task-123"]
        assert data.async_execution is True
        assert data.markdown is True

    def test_node_data_with_llm_guardrail(self):
        """Test NodeData for a task node with llm_guardrail."""
        guardrail = LLMGuardrailConfig(description="Validate task output accuracy")
        task_config = TaskConfig(llm_guardrail=guardrail)
        node_data = {
            "label": "Validated Task",
            "type": "task",
            "description": "Task with validation",
            "taskId": "task-789",
            "config": task_config,
            "llm_guardrail": guardrail,
        }
        data = NodeData(**node_data)
        assert data.llm_guardrail is not None
        assert data.llm_guardrail.description == "Validate task output accuracy"
        assert data.config.llm_guardrail is not None

    def test_node_data_missing_label(self):
        """Test NodeData validation with missing label."""
        with pytest.raises(ValidationError) as exc_info:
            NodeData()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "label" in missing_fields


class TestNode:
    """Test cases for Node schema."""

    def test_valid_node_minimal(self):
        """Test Node with minimal required fields."""
        position = Position(x=100, y=200)
        node_data = NodeData(label="Test Node")

        node = Node(id="node-1", type="agent", position=position, data=node_data)
        assert node.id == "node-1"
        assert node.type == "agent"
        assert node.position.x == 100
        assert node.position.y == 200
        assert node.data.label == "Test Node"
        assert node.width is None
        assert node.height is None
        assert node.selected is None
        assert node.positionAbsolute is None
        assert node.dragging is None
        assert node.style is None

    def test_valid_node_full(self):
        """Test Node with all fields."""
        position = Position(x=100, y=200)
        position_absolute = Position(x=150, y=250)
        node_data = NodeData(label="Full Node", role="agent")
        style = Style(background="#ffffff", border="1px solid #ccc")

        node = Node(
            id="node-1",
            type="agent",
            position=position,
            data=node_data,
            width=200.0,
            height=100.0,
            selected=True,
            positionAbsolute=position_absolute,
            dragging=False,
            style=style,
        )
        assert node.id == "node-1"
        assert node.type == "agent"
        assert node.width == 200.0
        assert node.height == 100.0
        assert node.selected is True
        assert node.positionAbsolute.x == 150
        assert node.positionAbsolute.y == 250
        assert node.dragging is False
        assert node.style.background == "#ffffff"

    def test_node_missing_required_fields(self):
        """Test Node validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            Node(id="node-1")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "type" in missing_fields
        assert "position" in missing_fields
        assert "data" in missing_fields


class TestEdge:
    """Test cases for Edge schema."""

    def test_valid_edge_minimal(self):
        """Test Edge with minimal required fields."""
        edge = Edge(source="node-1", target="node-2", id="edge-1")
        assert edge.source == "node-1"
        assert edge.target == "node-2"
        assert edge.id == "edge-1"
        assert edge.sourceHandle is None
        assert edge.targetHandle is None

    def test_valid_edge_full(self):
        """Test Edge with all fields."""
        edge = Edge(
            source="node-1",
            target="node-2",
            id="edge-1",
            sourceHandle="output",
            targetHandle="input",
        )
        assert edge.source == "node-1"
        assert edge.target == "node-2"
        assert edge.id == "edge-1"
        assert edge.sourceHandle == "output"
        assert edge.targetHandle == "input"

    def test_edge_missing_required_fields(self):
        """Test Edge validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            Edge(source="node-1")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "target" in missing_fields
        assert "id" in missing_fields
