"""Agent read models built from stored rows (AgentInDBBase, Agent)."""

from datetime import datetime

import pytest
from pydantic import ValidationError

from src.schemas.agent import Agent, AgentInDBBase
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestAgentInDBBase:
    """Test cases for AgentInDBBase schema."""

    def test_valid_agent_in_db_base(self):
        """Test AgentInDBBase with all required fields."""
        now = datetime.now()
        agent_data = {
            "id": "agent-123",
            "name": "DB Agent",
            "role": "db_analyst",
            "goal": "Analyze database",
            "backstory": "Database expert",
            "created_at": now,
            "updated_at": now,
        }
        agent = AgentInDBBase(**agent_data)
        assert agent.id == "agent-123"
        assert agent.name == "DB Agent"
        assert agent.role == "db_analyst"
        assert agent.goal == "Analyze database"
        assert agent.backstory == "Database expert"
        assert agent.created_at == now
        assert agent.updated_at == now

        # Should inherit all base class defaults
        assert agent.llm == DEFAULT_ENGINE_MODEL
        assert agent.tools == []
        assert agent.max_iter == 25
        assert agent.verbose is False
        assert agent.cache is True
        assert agent.memory is True
        assert agent.inject_date is True
        assert agent.date_format is None

    def test_agent_in_db_base_config(self):
        """Test AgentInDBBase Config class."""
        assert hasattr(AgentInDBBase, "model_config")
        assert AgentInDBBase.model_config.get("from_attributes") is True

    def test_agent_in_db_base_missing_fields(self):
        """Test AgentInDBBase validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            AgentInDBBase(name="Test Agent", role="test", goal="test", backstory="test")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "id" in missing_fields
        assert "created_at" in missing_fields
        assert "updated_at" in missing_fields

    def test_agent_in_db_base_datetime_conversion(self):
        """Test AgentInDBBase with datetime string conversion."""
        agent_data = {
            "id": "agent-456",
            "name": "DateTime Agent",
            "role": "datetime_analyst",
            "goal": "Handle datetime",
            "backstory": "Time expert",
            "created_at": "2023-01-01T12:00:00",
            "updated_at": "2023-01-01T12:00:00",
        }
        agent = AgentInDBBase(**agent_data)
        assert agent.id == "agent-456"
        assert isinstance(agent.created_at, datetime)
        assert isinstance(agent.updated_at, datetime)

    def test_agent_in_db_base_with_date_awareness(self):
        """Test AgentInDBBase with date awareness fields."""
        now = datetime.now()
        agent_data = {
            "id": "agent-date-aware",
            "name": "Date Aware Agent",
            "role": "temporal_analyst",
            "goal": "Analyze time-based data",
            "backstory": "Expert in temporal analysis",
            "created_at": now,
            "updated_at": now,
            "inject_date": True,
            "date_format": "%B %d, %Y",
        }
        agent = AgentInDBBase(**agent_data)
        assert agent.inject_date is True
        assert agent.date_format == "%B %d, %Y"


class TestAgent:
    """Test cases for Agent schema."""

    def test_agent_inheritance(self):
        """Test that Agent inherits from AgentInDBBase."""
        now = datetime.now()
        agent_data = {
            "id": "agent-789",
            "name": "Inherited Agent",
            "role": "inherited_analyst",
            "goal": "Test inheritance",
            "backstory": "Inheritance expert",
            "created_at": now,
            "updated_at": now,
        }
        agent = Agent(**agent_data)

        # Should have all AgentInDBBase attributes
        assert hasattr(agent, "id")
        assert hasattr(agent, "created_at")
        assert hasattr(agent, "updated_at")

        # Should have all AgentBase attributes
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

        # Verify values
        assert agent.id == "agent-789"
        assert agent.name == "Inherited Agent"
        assert agent.role == "inherited_analyst"
        assert agent.goal == "Test inheritance"
        assert agent.backstory == "Inheritance expert"
        assert agent.created_at == now
        assert agent.updated_at == now
        assert agent.llm == DEFAULT_ENGINE_MODEL  # Default from base
        assert agent.max_iter == 25  # Default from base
        assert agent.inject_date is True  # Default from base
        assert agent.date_format is None  # Default from base

    def test_agent_with_full_configuration(self):
        """Test Agent with full configuration."""
        now = datetime.now()
        agent_data = {
            "id": "agent-full",
            "name": "Fully Configured Agent",
            "role": "full_analyst",
            "goal": "Full analysis",
            "backstory": "Comprehensive background",
            "llm": "gpt-4",
            "tools": ["tool1", "tool2", "tool3"],
            "function_calling_llm": "gpt-3.5-turbo",
            "max_iter": 100,
            "max_rpm": 500,
            "max_execution_time": 3600,
            "verbose": True,
            "allow_delegation": True,
            "cache": False,
            "memory": False,
            "embedder_config": {"model": "bert", "size": 768},
            "system_template": "System: {prompt}",
            "prompt_template": "User: {input}",
            "response_template": "Assistant: {output}",
            "allow_code_execution": True,
            "code_execution_mode": "sandbox",
            "max_retry_limit": 10,
            "use_system_prompt": False,
            "respect_context_window": False,
            "knowledge_sources": [{"type": "wiki", "url": "wikipedia.org"}],
            "inject_date": False,
            "date_format": "%Y-%m-%d %H:%M:%S",
            "created_at": now,
            "updated_at": now,
        }
        agent = Agent(**agent_data)

        # Verify all fields are set correctly
        assert agent.id == "agent-full"
        assert agent.name == "Fully Configured Agent"
        assert agent.role == "full_analyst"
        assert agent.goal == "Full analysis"
        assert agent.backstory == "Comprehensive background"
        assert agent.llm == "gpt-4"
        assert agent.tools == ["tool1", "tool2", "tool3"]
        assert agent.function_calling_llm == "gpt-3.5-turbo"
        assert agent.max_iter == 100
        assert agent.max_rpm == 500
        assert agent.max_execution_time == 3600
        assert agent.verbose is True
        assert agent.allow_delegation is True
        assert agent.cache is False
        assert agent.memory is False
        assert agent.embedder_config == {"model": "bert", "size": 768}
        assert agent.system_template == "System: {prompt}"
        assert agent.prompt_template == "User: {input}"
        assert agent.response_template == "Assistant: {output}"
        assert agent.allow_code_execution is False  # Security: Always forced to False
        assert agent.code_execution_mode == "sandbox"
        assert agent.max_retry_limit == 10
        assert agent.use_system_prompt is False
        assert agent.respect_context_window is False
        assert agent.knowledge_sources == [{"type": "wiki", "url": "wikipedia.org"}]
        assert agent.inject_date is False
        assert agent.date_format == "%Y-%m-%d %H:%M:%S"
        assert agent.created_at == now
        assert agent.updated_at == now


class TestSkillsOnExistingRows:
    """A field added to an existing table has to tolerate the rows already in it.

    `skills` is a nullable column, so every agent created before it existed
    holds NULL. Declared as a bare `List[str]` that rejected None, which did not
    fail on the row itself — it failed the whole LIST endpoint with a 500 the
    moment one such row existed, and the symptom was a skill selection silently
    not reaching a run.
    """

    def test_a_null_skills_column_reads_as_an_empty_list(self):
        from src.schemas.agent import Agent as AgentSchema

        agent = AgentSchema.model_validate(
            {
                "id": "a",
                "name": "n",
                "role": "r",
                "goal": "g",
                "backstory": "b",
                "created_at": "2026-01-01T00:00:00",
                "updated_at": "2026-01-01T00:00:00",
                "skills": None,
            }
        )
        assert agent.skills == []

    def test_a_populated_skills_column_is_preserved(self):
        from src.schemas.agent import Agent as AgentSchema

        agent = AgentSchema.model_validate(
            {
                "id": "a",
                "name": "n",
                "role": "r",
                "goal": "g",
                "backstory": "b",
                "created_at": "2026-01-01T00:00:00",
                "updated_at": "2026-01-01T00:00:00",
                "skills": ["tracking-agentic-ai-news"],
            }
        )
        assert agent.skills == ["tracking-agentic-ai-news"]
