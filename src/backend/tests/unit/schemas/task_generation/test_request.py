"""TaskGenerationRequest, its agent and advanced config, and available_tools."""

import pytest
from pydantic import ValidationError

from src.schemas.task_generation import AdvancedConfig, Agent, TaskGenerationRequest


class TestAgent:
    """Test cases for Agent schema."""

    def test_valid_agent(self):
        """Test Agent with valid data."""
        agent_data = {
            "name": "data_analyst",
            "role": "Senior Data Analyst",
            "goal": "Analyze complex datasets to extract meaningful insights",
            "backstory": "Expert with 10 years of experience in data science and analytics",
        }
        agent = Agent(**agent_data)
        assert agent.name == "data_analyst"
        assert agent.role == "Senior Data Analyst"
        assert agent.goal == "Analyze complex datasets to extract meaningful insights"
        assert (
            agent.backstory
            == "Expert with 10 years of experience in data science and analytics"
        )

    def test_agent_missing_required_fields(self):
        """Test Agent validation with missing required fields."""
        required_fields = ["name", "role", "goal", "backstory"]

        for missing_field in required_fields:
            agent_data = {
                "name": "test_agent",
                "role": "Test Role",
                "goal": "Test Goal",
                "backstory": "Test Backstory",
            }
            del agent_data[missing_field]

            with pytest.raises(ValidationError) as exc_info:
                Agent(**agent_data)

            errors = exc_info.value.errors()
            missing_fields = [
                error["loc"][0] for error in errors if error["type"] == "missing"
            ]
            assert missing_field in missing_fields

    def test_agent_empty_fields(self):
        """Test Agent with empty string fields."""
        agent_data = {"name": "", "role": "", "goal": "", "backstory": ""}
        agent = Agent(**agent_data)
        assert agent.name == ""
        assert agent.role == ""
        assert agent.goal == ""
        assert agent.backstory == ""

    def test_agent_long_content(self):
        """Test Agent with long field values."""
        long_text = "A" * 1000
        agent_data = {
            "name": "long_content_agent",
            "role": long_text,
            "goal": long_text,
            "backstory": long_text,
        }
        agent = Agent(**agent_data)
        assert len(agent.role) == 1000
        assert len(agent.goal) == 1000
        assert len(agent.backstory) == 1000

    def test_agent_special_characters(self):
        """Test Agent with special characters."""
        agent_data = {
            "name": "ai_ml_agent_v2.1",
            "role": "AI/ML Engineer & Data Scientist",
            "goal": "Build & deploy ML models (95% accuracy)",
            "backstory": "PhD in CS, specializes in NLP/CV @TechCorp",
        }
        agent = Agent(**agent_data)
        assert "ai_ml_agent_v2.1" == agent.name
        assert "&" in agent.role
        assert "95%" in agent.goal
        assert "@TechCorp" in agent.backstory

    def test_agent_realistic_examples(self):
        """Test Agent with realistic examples."""
        agents = [
            {
                "name": "research_analyst",
                "role": "Research Analyst",
                "goal": "Conduct comprehensive market research and analysis",
                "backstory": "Former management consultant with expertise in market analysis and strategic planning",
            },
            {
                "name": "content_writer",
                "role": "Technical Content Writer",
                "goal": "Create clear and engaging technical documentation",
                "backstory": "Technical writer with 8 years of experience in software documentation and developer relations",
            },
            {
                "name": "qa_engineer",
                "role": "Quality Assurance Engineer",
                "goal": "Ensure software quality through comprehensive testing",
                "backstory": "QA professional with expertise in automated testing and quality processes",
            },
        ]

        for agent_data in agents:
            agent = Agent(**agent_data)
            assert len(agent.name) > 0
            assert len(agent.role) > 0
            assert len(agent.goal) > 0
            assert len(agent.backstory) > 0


class TestTaskGenerationRequest:
    """Test cases for TaskGenerationRequest schema."""

    def test_valid_task_generation_request_minimal(self):
        """Test TaskGenerationRequest with minimal required fields."""
        request_data = {"text": "Generate a task for data analysis"}
        request = TaskGenerationRequest(**request_data)
        assert request.text == "Generate a task for data analysis"
        assert request.model is None
        assert request.agent is None
        assert request.markdown is False  # Default

    def test_valid_task_generation_request_complete(self):
        """Test TaskGenerationRequest with all fields."""
        agent = Agent(
            name="analyst",
            role="Data Analyst",
            goal="Analyze data",
            backstory="Experienced analyst",
        )

        request_data = {
            "text": "Create a comprehensive analysis task for sales data",
            "model": "gpt-4",
            "agent": agent,
            "markdown": True,
        }
        request = TaskGenerationRequest(**request_data)
        assert request.text == "Create a comprehensive analysis task for sales data"
        assert request.model == "gpt-4"
        assert request.agent == agent
        assert request.agent.name == "analyst"
        assert request.markdown is True

    def test_task_generation_request_missing_text(self):
        """Test TaskGenerationRequest validation with missing text."""
        with pytest.raises(ValidationError) as exc_info:
            TaskGenerationRequest(model="gpt-4")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "text" in missing_fields

    def test_task_generation_request_empty_text(self):
        """Test TaskGenerationRequest with empty text."""
        request = TaskGenerationRequest(text="")
        assert request.text == ""

    def test_task_generation_request_various_models(self):
        """Test TaskGenerationRequest with various model values."""
        models = [
            "gpt-4",
            "gpt-3.5-turbo",
            "claude-3-opus-20240229",
            "databricks-llama-4-maverick",
            "local-model-v1.0",
        ]

        for model in models:
            request = TaskGenerationRequest(text="Generate task", model=model)
            assert request.model == model

    def test_task_generation_request_with_agent_object(self):
        """Test TaskGenerationRequest with agent object."""
        agent = Agent(
            name="specialized_agent",
            role="Domain Expert",
            goal="Provide specialized knowledge",
            backstory="Expert in specific domain with years of experience",
        )

        request = TaskGenerationRequest(text="Generate a specialized task", agent=agent)
        assert request.agent.name == "specialized_agent"
        assert request.agent.role == "Domain Expert"

    def test_task_generation_request_markdown_variations(self):
        """Test TaskGenerationRequest with markdown variations."""
        # Markdown enabled
        request_markdown = TaskGenerationRequest(
            text="Generate task with markdown", markdown=True
        )
        assert request_markdown.markdown is True

        # Markdown disabled
        request_no_markdown = TaskGenerationRequest(
            text="Generate task without markdown", markdown=False
        )
        assert request_no_markdown.markdown is False

        # Default markdown (should be False)
        request_default = TaskGenerationRequest(
            text="Generate task with default markdown"
        )
        assert request_default.markdown is False


class TestTaskGenerationRequestAvailableTools:
    """Test cases for the available_tools field on TaskGenerationRequest."""

    def test_task_generation_request_available_tools(self):
        """Test TaskGenerationRequest with the new optional available_tools field."""
        tools = [
            {"name": "SerperDevTool", "description": "Web search tool"},
            {"name": "GenieTool", "description": "Internal data query tool"},
        ]
        request = TaskGenerationRequest(
            text="Analyze quarterly sales data", available_tools=tools
        )
        assert request.available_tools is not None
        assert len(request.available_tools) == 2
        assert request.available_tools[0]["name"] == "SerperDevTool"
        assert request.available_tools[1]["description"] == "Internal data query tool"

    def test_task_generation_request_available_tools_default_none(self):
        """Test TaskGenerationRequest available_tools defaults to None."""
        request = TaskGenerationRequest(text="Generate a task")
        assert request.available_tools is None

    def test_task_generation_request_available_tools_empty_list(self):
        """Test TaskGenerationRequest with explicitly empty available_tools."""
        request = TaskGenerationRequest(text="Generate a task", available_tools=[])
        assert request.available_tools == []


class TestAdvancedConfig:
    """Test cases for AdvancedConfig schema."""

    def test_valid_advanced_config_defaults(self):
        """Test AdvancedConfig with default values."""
        config = AdvancedConfig()
        assert config.async_execution is False
        assert config.context == []
        assert config.output_json is None
        assert config.output_pydantic is None
        assert config.output_file is None
        assert config.human_input is False
        assert config.retry_on_fail is True
        assert config.max_retries == 3
        assert config.timeout is None
        assert config.priority == 1
        assert config.dependencies == []
        assert config.callback is None
        assert config.error_handling == "default"
        assert config.output_parser is None
        assert config.cache_response is True
        assert config.cache_ttl == 3600
        assert config.markdown is False

    def test_valid_advanced_config_custom(self):
        """Test AdvancedConfig with custom values."""
        config_data = {
            "async_execution": True,
            "context": ["task1", "task2", "task3"],
            "output_json": {
                "type": "object",
                "properties": {"result": {"type": "string"}},
            },
            "output_pydantic": "MyOutputModel",
            "output_file": "/path/to/output.json",
            "human_input": True,
            "retry_on_fail": False,
            "max_retries": 5,
            "timeout": 300,
            "priority": 10,
            "dependencies": ["dep1", "dep2"],
            "callback": "my_callback_function",
            "error_handling": "strict",
            "output_parser": "json_parser",
            "cache_response": False,
            "cache_ttl": 7200,
            "markdown": True,
        }
        config = AdvancedConfig(**config_data)
        assert config.async_execution is True
        assert config.context == ["task1", "task2", "task3"]
        assert config.output_json == {
            "type": "object",
            "properties": {"result": {"type": "string"}},
        }
        assert config.output_pydantic == "MyOutputModel"
        assert config.output_file == "/path/to/output.json"
        assert config.human_input is True
        assert config.retry_on_fail is False
        assert config.max_retries == 5
        assert config.timeout == 300
        assert config.priority == 10
        assert config.dependencies == ["dep1", "dep2"]
        assert config.callback == "my_callback_function"
        assert config.error_handling == "strict"
        assert config.output_parser == "json_parser"
        assert config.cache_response is False
        assert config.cache_ttl == 7200
        assert config.markdown is True

    def test_advanced_config_context_scenarios(self):
        """Test AdvancedConfig with various context scenarios."""
        # Empty context
        config_empty = AdvancedConfig(context=[])
        assert config_empty.context == []

        # Single context task
        config_single = AdvancedConfig(context=["prerequisite_task"])
        assert config_single.context == ["prerequisite_task"]

        # Multiple context tasks
        config_multiple = AdvancedConfig(
            context=["setup_task", "data_prep_task", "validation_task"]
        )
        assert len(config_multiple.context) == 3
        assert "setup_task" in config_multiple.context

    def test_advanced_config_output_configurations(self):
        """Test AdvancedConfig with various output configurations."""
        # JSON output schema
        json_config = AdvancedConfig(
            output_json={
                "type": "object",
                "properties": {
                    "status": {"type": "string"},
                    "results": {"type": "array"},
                    "confidence": {"type": "number"},
                },
                "required": ["status", "results"],
            }
        )
        assert "properties" in json_config.output_json
        assert "status" in json_config.output_json["properties"]

        # Pydantic model output
        pydantic_config = AdvancedConfig(output_pydantic="AnalysisResult")
        assert pydantic_config.output_pydantic == "AnalysisResult"

        # File output
        file_config = AdvancedConfig(output_file="/outputs/analysis_results.json")
        assert file_config.output_file == "/outputs/analysis_results.json"

    def test_advanced_config_retry_and_timeout(self):
        """Test AdvancedConfig retry and timeout configurations."""
        # High retry configuration
        retry_config = AdvancedConfig(retry_on_fail=True, max_retries=10, timeout=600)
        assert retry_config.retry_on_fail is True
        assert retry_config.max_retries == 10
        assert retry_config.timeout == 600

        # No retry configuration
        no_retry_config = AdvancedConfig(retry_on_fail=False, max_retries=0)
        assert no_retry_config.retry_on_fail is False
        assert no_retry_config.max_retries == 0

    def test_advanced_config_priority_and_dependencies(self):
        """Test AdvancedConfig priority and dependency configurations."""
        # High priority with dependencies
        priority_config = AdvancedConfig(
            priority=100,
            dependencies=["critical_setup", "data_validation", "security_check"],
        )
        assert priority_config.priority == 100
        assert len(priority_config.dependencies) == 3
        assert "critical_setup" in priority_config.dependencies

        # Low priority, no dependencies
        simple_config = AdvancedConfig(priority=1, dependencies=[])
        assert simple_config.priority == 1
        assert simple_config.dependencies == []

    def test_advanced_config_caching_configurations(self):
        """Test AdvancedConfig caching configurations."""
        # Long cache configuration
        long_cache = AdvancedConfig(cache_response=True, cache_ttl=86400)  # 24 hours
        assert long_cache.cache_response is True
        assert long_cache.cache_ttl == 86400

        # No cache configuration
        no_cache = AdvancedConfig(cache_response=False, cache_ttl=0)
        assert no_cache.cache_response is False
        assert no_cache.cache_ttl == 0
