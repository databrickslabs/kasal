"""AgentBase and AgentCreate field defaults and validation."""

import pytest
from pydantic import ValidationError

from src.schemas.agent import AgentBase, AgentCreate
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestAgentBase:
    """Test cases for AgentBase schema."""

    def test_valid_agent_base_minimal(self):
        """Test AgentBase with minimal required fields."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data effectively",
            "backstory": "Expert in data analysis",
        }
        agent = AgentBase(**agent_data)
        assert agent.name == "Unnamed Agent"  # Default value
        assert agent.role == "analyst"
        assert agent.goal == "Analyze data effectively"
        assert agent.backstory == "Expert in data analysis"
        assert agent.llm == DEFAULT_ENGINE_MODEL  # Default
        assert agent.tools == []  # Default empty list
        assert agent.function_calling_llm is None
        assert agent.max_iter == 25  # Default
        assert agent.max_rpm == 10  # Default to avoid rate limits
        assert agent.max_execution_time is None
        assert agent.verbose is False  # Default
        assert agent.allow_delegation is False  # Default
        assert agent.cache is True  # Default
        assert agent.memory is True  # Default
        assert agent.embedder_config is None
        assert agent.system_template is None
        assert agent.prompt_template is None
        assert agent.response_template is None
        assert agent.allow_code_execution is False  # Default
        assert agent.code_execution_mode == "safe"  # Default
        assert agent.max_retry_limit == 2  # Default
        assert agent.use_system_prompt is True  # Default
        assert agent.respect_context_window is True  # Default
        assert agent.knowledge_sources == []  # Default empty list
        # Date awareness fields (CrewAI 1.9+)
        assert agent.inject_date is True  # Default enabled
        assert agent.date_format is None  # Default to None (ISO format)

    def test_valid_agent_base_full(self):
        """Test AgentBase with all fields specified."""
        agent_data = {
            "name": "Senior Data Analyst",
            "role": "senior_analyst",
            "goal": "Perform advanced data analysis and insights",
            "backstory": "10 years of experience in data science",
            "llm": "gpt-4",
            "tools": ["pandas", "numpy", "scipy"],
            "function_calling_llm": "gpt-3.5-turbo",
            "max_iter": 50,
            "max_rpm": 100,
            "max_execution_time": 1200,
            "verbose": True,
            "allow_delegation": True,
            "cache": False,
            "memory": False,
            "embedder_config": {"model": "databricks-gte-large-en", "dimension": 1024},
            "system_template": "You are a data analyst",
            "prompt_template": "Analyze: {data}",
            "response_template": "Result: {result}",
            "allow_code_execution": True,
            "code_execution_mode": "unsafe",
            "max_retry_limit": 5,
            "use_system_prompt": False,
            "respect_context_window": False,
            "knowledge_sources": [{"type": "document", "path": "/docs"}],
            "inject_date": False,
            "date_format": "%B %d, %Y",
        }
        agent = AgentBase(**agent_data)
        assert agent.name == "Senior Data Analyst"
        assert agent.role == "senior_analyst"
        assert agent.goal == "Perform advanced data analysis and insights"
        assert agent.backstory == "10 years of experience in data science"
        assert agent.llm == "gpt-4"
        assert agent.tools == ["pandas", "numpy", "scipy"]
        assert agent.function_calling_llm == "gpt-3.5-turbo"
        assert agent.max_iter == 50
        assert agent.max_rpm == 100
        assert agent.max_execution_time == 1200
        assert agent.verbose is True
        assert agent.allow_delegation is True
        assert agent.cache is False
        assert agent.memory is False
        assert agent.embedder_config == {
            "model": "databricks-gte-large-en",
            "dimension": 1024,
        }
        assert agent.system_template == "You are a data analyst"
        assert agent.prompt_template == "Analyze: {data}"
        assert agent.response_template == "Result: {result}"
        assert agent.allow_code_execution is False  # Security: Always forced to False
        assert agent.code_execution_mode == "unsafe"
        assert agent.max_retry_limit == 5
        assert agent.use_system_prompt is False
        assert agent.respect_context_window is False
        assert agent.knowledge_sources == [{"type": "document", "path": "/docs"}]
        # Date awareness fields
        assert agent.inject_date is False
        assert agent.date_format == "%B %d, %Y"

    def test_agent_base_missing_required_fields(self):
        """Test AgentBase validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            AgentBase(name="Test Agent")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "role" in missing_fields
        assert "goal" in missing_fields
        assert "backstory" in missing_fields

    def test_agent_base_empty_strings(self):
        """Test AgentBase with empty strings for required fields."""
        agent_data = {"name": "", "role": "", "goal": "", "backstory": ""}
        agent = AgentBase(**agent_data)
        assert agent.name == ""
        assert agent.role == ""
        assert agent.goal == ""
        assert agent.backstory == ""

    def test_agent_base_boolean_conversions(self):
        """Test AgentBase boolean field conversions."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "verbose": "true",
            "allow_delegation": 1,
            "cache": 0,
            "memory": "false",
        }
        agent = AgentBase(**agent_data)
        assert agent.verbose is True
        assert agent.allow_delegation is True
        assert agent.cache is False
        assert agent.memory is False

    def test_agent_base_integer_validations(self):
        """Test AgentBase integer field validations."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "max_iter": "30",  # String that can be converted
            "max_retry_limit": 3.0,  # Float that can be converted
        }
        agent = AgentBase(**agent_data)
        assert agent.max_iter == 30
        assert agent.max_retry_limit == 3
        assert isinstance(agent.max_iter, int)
        assert isinstance(agent.max_retry_limit, int)


class TestAgentCreate:
    """Test cases for AgentCreate schema."""

    def test_agent_create_inheritance(self):
        """Test that AgentCreate inherits from AgentBase."""
        agent_data = {
            "name": "New Agent",
            "role": "developer",
            "goal": "Develop software",
            "backstory": "Software developer",
        }
        agent = AgentCreate(**agent_data)

        # Should have all base class attributes
        assert hasattr(agent, "name")
        assert hasattr(agent, "role")
        assert hasattr(agent, "goal")
        assert hasattr(agent, "backstory")
        assert hasattr(agent, "llm")
        assert hasattr(agent, "tools")
        assert hasattr(agent, "max_iter")
        assert hasattr(agent, "verbose")
        assert hasattr(agent, "cache")
        assert hasattr(agent, "memory")
        assert hasattr(agent, "inject_date")
        assert hasattr(agent, "date_format")

        # Should behave like base class
        assert agent.name == "New Agent"
        assert agent.role == "developer"
        assert agent.goal == "Develop software"
        assert agent.backstory == "Software developer"
        assert agent.llm == DEFAULT_ENGINE_MODEL  # Default
        assert agent.max_iter == 25  # Default
        assert agent.inject_date is True  # Default
        assert agent.date_format is None  # Default

    def test_agent_create_with_custom_values(self):
        """Test AgentCreate with custom values."""
        agent_data = {
            "name": "Custom Agent",
            "role": "researcher",
            "goal": "Research topics",
            "backstory": "Academic researcher",
            "llm": "claude-3",
            "tools": ["search", "summarize"],
            "max_iter": 40,
            "verbose": True,
        }
        agent = AgentCreate(**agent_data)
        assert agent.name == "Custom Agent"
        assert agent.role == "researcher"
        assert agent.llm == "claude-3"
        assert agent.tools == ["search", "summarize"]
        assert agent.max_iter == 40
        assert agent.verbose is True

    def test_agent_create_with_date_awareness(self):
        """Test AgentCreate with date awareness fields."""
        agent_data = {
            "name": "Time-Aware Agent",
            "role": "scheduler",
            "goal": "Schedule meetings based on current date",
            "backstory": "Expert scheduler",
            "inject_date": True,
            "date_format": "%A, %B %d, %Y",
        }
        agent = AgentCreate(**agent_data)
        assert agent.inject_date is True
        assert agent.date_format == "%A, %B %d, %Y"
