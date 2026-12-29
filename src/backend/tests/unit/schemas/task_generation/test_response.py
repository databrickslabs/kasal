"""TaskGenerationResponse, its llm_guardrail and its tools union."""

import pytest
from pydantic import ValidationError

from src.schemas.task_generation import (
    AdvancedConfig,
    LLMGuardrailConfig,
    TaskGenerationResponse,
)


class TestTaskGenerationResponse:
    """Test cases for TaskGenerationResponse schema."""

    def test_valid_task_generation_response_minimal(self):
        """Test TaskGenerationResponse with minimal required fields."""
        response_data = {
            "name": "data_analysis_task",
            "description": "Analyze the provided dataset to identify key trends",
            "expected_output": "A comprehensive analysis report with insights and recommendations",
        }
        response = TaskGenerationResponse(**response_data)
        assert response.name == "data_analysis_task"
        assert (
            response.description
            == "Analyze the provided dataset to identify key trends"
        )
        assert (
            response.expected_output
            == "A comprehensive analysis report with insights and recommendations"
        )
        assert response.tools == []  # Default
        assert isinstance(response.advanced_config, AdvancedConfig)

    def test_valid_task_generation_response_complete(self):
        """Test TaskGenerationResponse with all fields."""
        tools = [
            {"name": "pandas", "type": "data_processing"},
            {"name": "matplotlib", "type": "visualization"},
            {"name": "scikit-learn", "type": "machine_learning"},
        ]

        advanced_config = AdvancedConfig(
            async_execution=True, timeout=300, priority=5, cache_response=True
        )

        response_data = {
            "name": "comprehensive_analysis",
            "description": "Perform comprehensive data analysis with multiple tools",
            "expected_output": "Detailed analysis report with visualizations and ML insights",
            "tools": tools,
            "advanced_config": advanced_config,
        }
        response = TaskGenerationResponse(**response_data)
        assert response.name == "comprehensive_analysis"
        assert (
            response.description
            == "Perform comprehensive data analysis with multiple tools"
        )
        assert (
            response.expected_output
            == "Detailed analysis report with visualizations and ML insights"
        )
        assert len(response.tools) == 3
        assert response.tools[0]["name"] == "pandas"
        assert response.advanced_config.async_execution is True
        assert response.advanced_config.timeout == 300

    def test_task_generation_response_missing_required_fields(self):
        """Test TaskGenerationResponse validation with missing required fields."""
        required_fields = ["name", "description", "expected_output"]

        for missing_field in required_fields:
            response_data = {
                "name": "test_task",
                "description": "Test description",
                "expected_output": "Test output",
            }
            del response_data[missing_field]

            with pytest.raises(ValidationError) as exc_info:
                TaskGenerationResponse(**response_data)

            errors = exc_info.value.errors()
            missing_fields = [
                error["loc"][0] for error in errors if error["type"] == "missing"
            ]
            assert missing_field in missing_fields

    def test_task_generation_response_tools_validation(self):
        """Test TaskGenerationResponse tools validation."""
        # Empty tools list
        response_empty_tools = TaskGenerationResponse(
            name="task", description="description", expected_output="output", tools=[]
        )
        assert response_empty_tools.tools == []

        # Complex tools configuration
        complex_tools = [
            {
                "name": "database_connector",
                "type": "data_source",
                "config": {"host": "localhost", "port": 5432, "database": "analytics"},
                "credentials": {"username": "analyst", "password_env": "DB_PASSWORD"},
            },
            {
                "name": "ml_pipeline",
                "type": "processing",
                "version": "2.1.0",
                "parameters": {
                    "algorithm": "random_forest",
                    "n_estimators": 100,
                    "max_depth": 10,
                },
            },
        ]

        response_complex_tools = TaskGenerationResponse(
            name="ml_analysis_task",
            description="Machine learning analysis with database integration",
            expected_output="ML model predictions and analysis results",
            tools=complex_tools,
        )
        assert len(response_complex_tools.tools) == 2
        assert response_complex_tools.tools[0]["name"] == "database_connector"
        assert (
            response_complex_tools.tools[1]["parameters"]["algorithm"]
            == "random_forest"
        )

    def test_task_generation_response_advanced_config_default(self):
        """Test TaskGenerationResponse with default AdvancedConfig."""
        response = TaskGenerationResponse(
            name="default_config_task",
            description="Task with default advanced configuration",
            expected_output="Standard task output",
        )

        # Should have default AdvancedConfig values
        assert response.advanced_config.async_execution is False
        assert response.advanced_config.retry_on_fail is True
        assert response.advanced_config.max_retries == 3
        assert response.advanced_config.cache_response is True
        assert response.advanced_config.cache_ttl == 3600

    def test_task_generation_response_realistic_examples(self):
        """Test TaskGenerationResponse with realistic examples."""
        # Data analysis task
        data_analysis = TaskGenerationResponse(
            name="sales_data_analysis",
            description="Analyze quarterly sales data to identify trends and generate insights",
            expected_output="Quarterly sales analysis report with trend identification, performance metrics, and strategic recommendations",
            tools=[
                {"name": "pandas", "type": "data_processing"},
                {"name": "plotly", "type": "visualization"},
                {"name": "prophet", "type": "forecasting"},
            ],
            advanced_config=AdvancedConfig(
                timeout=600, priority=8, cache_response=True, cache_ttl=7200
            ),
        )
        assert "sales" in data_analysis.name
        assert "quarterly" in data_analysis.description
        assert len(data_analysis.tools) == 3

        # Content generation task
        content_generation = TaskGenerationResponse(
            name="technical_documentation",
            description="Generate comprehensive technical documentation for API endpoints",
            expected_output="Complete API documentation with examples, parameters, and response schemas",
            tools=[
                {"name": "swagger_parser", "type": "api_analysis"},
                {"name": "markdown_generator", "type": "documentation"},
            ],
            advanced_config=AdvancedConfig(
                markdown=True,
                output_file="/docs/api_documentation.md",
                human_input=True,
            ),
        )
        assert content_generation.advanced_config.markdown is True
        assert content_generation.advanced_config.human_input is True


class TestLLMGuardrailConfig:
    """Test cases for LLMGuardrailConfig schema in task generation."""

    def test_valid_llm_guardrail_config(self):
        """Test valid LLMGuardrailConfig creation."""
        config = LLMGuardrailConfig(description="Validate output format and accuracy")
        assert config.description == "Validate output format and accuracy"
        # llm_model now defaults to None — the guardrail uses the run's model
        # (the chat-input selection), resolved server-side at execution.
        assert config.llm_model is None

    def test_llm_guardrail_config_with_custom_model(self):
        """Test LLMGuardrailConfig with custom LLM model."""
        config = LLMGuardrailConfig(
            description="Check for factual accuracy", llm_model="gpt-4"
        )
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


class TestTaskGenerationResponseWithGuardrail:
    """Test cases for TaskGenerationResponse with llm_guardrail field."""

    def test_task_generation_response_with_guardrail(self):
        """Test TaskGenerationResponse with llm_guardrail."""
        guardrail = LLMGuardrailConfig(
            description="Ensure output meets quality standards"
        )
        response = TaskGenerationResponse(
            name="validated_task",
            description="Task with output validation",
            expected_output="Validated analysis report",
            llm_guardrail=guardrail,
        )
        assert response.llm_guardrail is not None
        assert (
            response.llm_guardrail.description
            == "Ensure output meets quality standards"
        )
        assert response.llm_guardrail.llm_model is None

    def test_task_generation_response_without_guardrail(self):
        """Test TaskGenerationResponse without llm_guardrail (default None)."""
        response = TaskGenerationResponse(
            name="simple_task",
            description="Task without validation",
            expected_output="Simple output",
        )
        assert response.llm_guardrail is None

    def test_task_generation_response_guardrail_serialization(self):
        """Test TaskGenerationResponse serialization with llm_guardrail."""
        guardrail = LLMGuardrailConfig(
            description="Validate data integrity", llm_model="claude-3-opus"
        )
        response = TaskGenerationResponse(
            name="serialization_test",
            description="Test serialization",
            expected_output="Serialized output",
            llm_guardrail=guardrail,
        )
        response_dict = response.model_dump()
        assert (
            response_dict["llm_guardrail"]["description"] == "Validate data integrity"
        )
        assert response_dict["llm_guardrail"]["llm_model"] == "claude-3-opus"

    def test_task_generation_response_guardrail_null_explicit(self):
        """Test TaskGenerationResponse with explicitly null guardrail."""
        response = TaskGenerationResponse(
            name="explicit_null_task",
            description="Task with explicit null guardrail",
            expected_output="Output",
            llm_guardrail=None,
        )
        assert response.llm_guardrail is None


class TestTaskGenerationResponseToolsUnion:
    """Test cases for the tools field accepting List[Union[str, Dict[str, Any]]]."""

    def test_task_generation_response_tools_string_type(self):
        """Test TaskGenerationResponse tools accepts a list of strings."""
        response = TaskGenerationResponse(
            name="string_tools_task",
            description="Task with string tool names",
            expected_output="Output with string tools",
            tools=["SerperDevTool", "GenieTool", "ScrapeWebsiteTool"],
        )
        assert len(response.tools) == 3
        assert all(isinstance(t, str) for t in response.tools)
        assert response.tools[0] == "SerperDevTool"

    def test_task_generation_response_tools_mixed_type(self):
        """Test TaskGenerationResponse tools accepts mix of str and dict."""
        response = TaskGenerationResponse(
            name="mixed_tools_task",
            description="Task with mixed tool types",
            expected_output="Output with mixed tools",
            tools=[
                "SerperDevTool",
                {"name": "GenieTool", "config": {"space_id": "abc123"}},
                "ScrapeWebsiteTool",
            ],
        )
        assert len(response.tools) == 3
        assert isinstance(response.tools[0], str)
        assert isinstance(response.tools[1], dict)
        assert isinstance(response.tools[2], str)
        assert response.tools[1]["name"] == "GenieTool"

    def test_task_generation_response_tools_dict_type(self):
        """Test TaskGenerationResponse tools accepts a list of dicts."""
        response = TaskGenerationResponse(
            name="dict_tools_task",
            description="Task with dict tool configurations",
            expected_output="Output with dict tools",
            tools=[
                {"name": "pandas", "type": "data_processing"},
                {"name": "matplotlib", "type": "visualization"},
                {"name": "scikit-learn", "type": "machine_learning"},
            ],
        )
        assert len(response.tools) == 3
        assert all(isinstance(t, dict) for t in response.tools)
        assert response.tools[0]["name"] == "pandas"
        assert response.tools[2]["type"] == "machine_learning"
