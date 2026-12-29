"""Agent schemas used together: create, update and read round trips."""

from datetime import datetime

from src.schemas.agent import Agent, AgentCreate, AgentLimitedUpdate, AgentUpdate
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestSchemaIntegration:
    """Integration tests for agent schema interactions."""

    def test_agent_creation_workflow(self):
        """Test complete agent creation workflow."""
        # Create agent
        create_data = {
            "name": "Workflow Agent",
            "role": "workflow_analyst",
            "goal": "Test workflow",
            "backstory": "Workflow expert",
            "llm": "claude-3",
            "tools": ["workflow_tool"],
            "verbose": True,
        }
        create_schema = AgentCreate(**create_data)

        # Update agent
        update_data = {"name": "Updated Workflow Agent", "max_iter": 50, "cache": False}
        update_schema = AgentUpdate(**update_data)

        # Limited update
        limited_update_data = {
            "role": "senior_workflow_analyst",
            "goal": "Advanced workflow testing",
        }
        limited_update_schema = AgentLimitedUpdate(**limited_update_data)

        # Simulate database entity
        now = datetime.now()
        db_data = {
            "id": "workflow-agent-1",
            "name": update_data["name"],  # Updated name
            "role": limited_update_data["role"],  # Limited update role
            "goal": limited_update_data["goal"],  # Limited update goal
            "backstory": create_schema.backstory,  # Original backstory
            "llm": create_schema.llm,  # Original llm
            "tools": create_schema.tools,  # Original tools
            "verbose": create_schema.verbose,  # Original verbose
            "max_iter": update_data["max_iter"],  # Updated max_iter
            "cache": update_data["cache"],  # Updated cache
            "created_at": now,
            "updated_at": now,
        }
        agent_response = Agent(**db_data)

        # Verify the complete workflow
        assert create_schema.name == "Workflow Agent"
        assert create_schema.llm == "claude-3"
        assert update_schema.name == "Updated Workflow Agent"
        assert update_schema.max_iter == 50
        assert limited_update_schema.role == "senior_workflow_analyst"
        assert agent_response.id == "workflow-agent-1"
        assert agent_response.name == "Updated Workflow Agent"  # From update
        assert agent_response.role == "senior_workflow_analyst"  # From limited update
        assert agent_response.goal == "Advanced workflow testing"  # From limited update
        assert agent_response.backstory == "Workflow expert"  # From creation
        assert agent_response.llm == "claude-3"  # From creation
        assert agent_response.max_iter == 50  # From update
        assert agent_response.cache is False  # From update

    def test_agent_configuration_scenarios(self):
        """Test different agent configuration scenarios."""
        # Basic agent
        basic_agent = AgentCreate(
            role="basic", goal="Basic tasks", backstory="Basic background"
        )
        assert basic_agent.name == "Unnamed Agent"
        assert basic_agent.llm == DEFAULT_ENGINE_MODEL
        assert basic_agent.max_iter == 25
        assert basic_agent.verbose is False
        assert basic_agent.inject_date is True
        assert basic_agent.date_format is None

        # Advanced agent
        advanced_agent = AgentCreate(
            name="Advanced AI",
            role="advanced",
            goal="Complex analysis",
            backstory="PhD in AI",
            llm="gpt-4",
            tools=["research", "analysis", "visualization"],
            max_iter=200,
            verbose=True,
            allow_code_execution=True,
            memory=True,
        )
        assert advanced_agent.name == "Advanced AI"
        assert advanced_agent.llm == "gpt-4"
        assert advanced_agent.tools == ["research", "analysis", "visualization"]
        assert advanced_agent.max_iter == 200
        assert advanced_agent.verbose is True
        assert (
            advanced_agent.allow_code_execution is False
        )  # Security: Always forced to False
        assert advanced_agent.memory is True

        # Specialized agent with templates
        specialized_agent = AgentCreate(
            name="Specialized Bot",
            role="specialist",
            goal="Domain-specific tasks",
            backstory="Domain expert",
            system_template="You are a specialist in {domain}",
            prompt_template="Analyze this {domain} problem: {problem}",
            response_template="Solution: {solution}",
            knowledge_sources=[{"type": "domain_docs", "path": "/domain"}],
        )
        assert specialized_agent.system_template == "You are a specialist in {domain}"
        assert (
            specialized_agent.prompt_template
            == "Analyze this {domain} problem: {problem}"
        )
        assert specialized_agent.response_template == "Solution: {solution}"
        assert specialized_agent.knowledge_sources == [
            {"type": "domain_docs", "path": "/domain"}
        ]

    def test_agent_update_scenarios(self):
        """Test different agent update scenarios."""
        # Performance tuning update
        performance_update = AgentUpdate(
            max_iter=300,
            max_rpm=1000,
            max_execution_time=7200,
            cache=True,
            respect_context_window=True,
        )
        assert performance_update.max_iter == 300
        assert performance_update.max_rpm == 1000
        assert performance_update.max_execution_time == 7200
        assert performance_update.cache is True
        assert performance_update.respect_context_window is True

        # Security update
        security_update = AgentUpdate(
            allow_code_execution=False,
            code_execution_mode="safe",
            allow_delegation=False,
            use_system_prompt=True,
        )
        assert security_update.allow_code_execution is False
        assert security_update.code_execution_mode == "safe"
        assert security_update.allow_delegation is False
        assert security_update.use_system_prompt is True

        # Content update
        content_update = AgentUpdate(
            system_template="Updated system template",
            prompt_template="Updated prompt template",
            response_template="Updated response template",
            knowledge_sources=[{"type": "updated_docs", "path": "/updated"}],
        )
        assert content_update.system_template == "Updated system template"
        assert content_update.prompt_template == "Updated prompt template"
        assert content_update.response_template == "Updated response template"
        assert content_update.knowledge_sources == [
            {"type": "updated_docs", "path": "/updated"}
        ]

    def test_date_awareness_workflow(self):
        """Test complete workflow with date awareness fields."""
        # Create agent with date awareness
        create_data = {
            "name": "Date Aware Agent",
            "role": "temporal_analyst",
            "goal": "Analyze time-sensitive data with current date context",
            "backstory": "Expert in temporal data analysis",
            "inject_date": True,
            "date_format": "%B %d, %Y",
        }
        create_schema = AgentCreate(**create_data)
        assert create_schema.inject_date is True
        assert create_schema.date_format == "%B %d, %Y"

        # Update date awareness settings
        update_data = {"inject_date": False, "date_format": "%Y-%m-%d"}
        update_schema = AgentUpdate(**update_data)
        assert update_schema.inject_date is False
        assert update_schema.date_format == "%Y-%m-%d"

        # Simulate database entity with updated values
        now = datetime.now()
        db_data = {
            "id": "date-aware-agent-1",
            "name": create_schema.name,
            "role": create_schema.role,
            "goal": create_schema.goal,
            "backstory": create_schema.backstory,
            "inject_date": update_schema.inject_date,  # Updated
            "date_format": update_schema.date_format,  # Updated
            "created_at": now,
            "updated_at": now,
        }
        agent_response = Agent(**db_data)

        assert agent_response.name == "Date Aware Agent"
        assert agent_response.inject_date is False  # Updated value
        assert agent_response.date_format == "%Y-%m-%d"  # Updated value
