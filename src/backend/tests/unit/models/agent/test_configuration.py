"""Agent model: LLM, tool, execution, memory and knowledge settings, and edge cases."""

from src.models.agent import Agent
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestAgentConfiguration:
    """Agent LLM, tool, execution, memory, template, code-execution, knowledge and tenant settings."""

    def test_agent_llm_configurations(self):
        """Test different LLM configurations."""
        # Test with different LLM providers
        llm_configs = [
            "gpt-4",
            "gpt-3.5-turbo",
            "claude-3-sonnet",
            DEFAULT_ENGINE_MODEL,
            "custom-model",
        ]

        for llm in llm_configs:
            agent = Agent(
                name=f"Agent for {llm}", role="Test Role", goal="Test Goal", llm=llm
            )
            assert agent.llm == llm

    def test_agent_tools_configuration(self):
        """Test different tools configurations."""
        # Arrange
        tools_configs = [
            [],  # No tools
            ["python_repl"],  # Single tool
            ["python_repl", "sql_query", "web_search"],  # Multiple tools
            [
                "custom_tool_1",
                "custom_tool_2",
                "custom_tool_3",
                "custom_tool_4",
            ],  # Many tools
        ]

        for tools in tools_configs:
            # Act
            agent = Agent(
                name="Tool Test Agent",
                role="Tool Tester",
                goal="Test different tool configurations",
                tools=tools,
            )

            # Assert
            assert agent.tools == tools
            assert isinstance(agent.tools, list)

    def test_agent_execution_settings(self):
        """Test agent execution settings configurations."""
        # Test low resource configuration
        low_resource_agent = Agent(
            name="Low Resource Agent",
            role="Basic Assistant",
            goal="Simple tasks",
            max_iter=5,
            max_rpm=1,
            max_execution_time=60,
            verbose=False,
            allow_delegation=False,
            cache=True,
        )

        # Test high resource configuration
        high_resource_agent = Agent(
            name="High Resource Agent",
            role="Complex Analyst",
            goal="Complex analysis tasks",
            max_iter=100,
            max_rpm=60,
            max_execution_time=7200,
            verbose=True,
            allow_delegation=True,
            cache=False,
        )

        # Assert
        assert low_resource_agent.max_iter == 5
        assert low_resource_agent.max_rpm == 1
        assert low_resource_agent.max_execution_time == 60
        assert low_resource_agent.verbose is False
        assert low_resource_agent.allow_delegation is False

        assert high_resource_agent.max_iter == 100
        assert high_resource_agent.max_rpm == 60
        assert high_resource_agent.max_execution_time == 7200
        assert high_resource_agent.verbose is True
        assert high_resource_agent.allow_delegation is True

    def test_agent_memory_and_embedder_config(self):
        """Test agent memory and embedder configurations."""
        # Arrange
        embedder_config = {
            "provider": "openai",
            "model": "text-embedding-ada-002",
            "dimensions": 1536,
            "max_tokens": 8000,
        }

        # Act
        agent = Agent(
            name="Memory Agent",
            role="Memory Specialist",
            goal="Remember and recall information",
            memory=True,
            embedder_config=embedder_config,
        )

        # Assert
        assert agent.memory is True
        assert agent.embedder_config == embedder_config
        assert agent.embedder_config["provider"] == "openai"
        assert agent.embedder_config["dimensions"] == 1536

    def test_agent_templates(self):
        """Test agent template configurations."""
        # Arrange
        system_template = "You are a helpful AI assistant specialized in {domain}."
        prompt_template = "User query: {query}\nContext: {context}\nPlease provide a detailed response."
        response_template = (
            "Response: {response}\nConfidence: {confidence}\nSources: {sources}"
        )

        # Act
        agent = Agent(
            name="Template Agent",
            role="Template Specialist",
            goal="Use custom templates",
            system_template=system_template,
            prompt_template=prompt_template,
            response_template=response_template,
        )

        # Assert
        assert agent.system_template == system_template
        assert agent.prompt_template == prompt_template
        assert agent.response_template == response_template
        assert "{domain}" in agent.system_template
        assert "{query}" in agent.prompt_template
        assert "{response}" in agent.response_template

    def test_agent_code_execution_settings(self):
        """Test agent code execution configurations."""
        # Test safe mode
        safe_agent = Agent(
            name="Safe Agent",
            role="Safe Executor",
            goal="Execute safe code only",
            allow_code_execution=True,
            code_execution_mode="safe",
        )

        # Test docker mode
        docker_agent = Agent(
            name="Docker Agent",
            role="Docker Executor",
            goal="Execute code in docker",
            allow_code_execution=True,
            code_execution_mode="docker",
        )

        # Test disabled code execution
        no_code_agent = Agent(
            name="No Code Agent",
            role="Text Only",
            goal="No code execution",
            allow_code_execution=False,
        )

        # Assert
        assert safe_agent.allow_code_execution is True
        assert safe_agent.code_execution_mode == "safe"

        assert docker_agent.allow_code_execution is True
        assert docker_agent.code_execution_mode == "docker"

        assert no_code_agent.allow_code_execution is False
        # Note: code_execution_mode default is applied by database
        assert (
            no_code_agent.code_execution_mode is None
            or no_code_agent.code_execution_mode == "safe"
        )

    def test_agent_knowledge_sources(self):
        """Test agent knowledge sources configurations."""
        # Arrange
        knowledge_sources = [
            "company_wiki",
            "technical_documentation",
            "previous_conversations",
            "external_apis",
            "database_schemas",
        ]

        # Act
        agent = Agent(
            name="Knowledge Agent",
            role="Knowledge Specialist",
            goal="Access and use various knowledge sources",
            knowledge_sources=knowledge_sources,
        )

        # Assert
        assert agent.knowledge_sources == knowledge_sources
        assert len(agent.knowledge_sources) == 5
        assert "company_wiki" in agent.knowledge_sources
        assert "database_schemas" in agent.knowledge_sources

    def test_agent_multi_tenant_fields(self):
        """Test multi-tenant fields for group isolation."""
        # Arrange
        group_id = "team-alpha"
        created_by_email = "leader@team-alpha.com"

        # Act
        agent = Agent(
            name="Team Agent",
            role="Team Assistant",
            goal="Help team members",
            group_id=group_id,
            created_by_email=created_by_email,
        )

        # Assert
        assert agent.group_id == group_id
        assert agent.created_by_email == created_by_email

    def test_agent_complex_json_fields(self):
        """Test Agent with complex JSON field configurations."""
        # Arrange
        complex_embedder_config = {
            "provider": "custom",
            "model_config": {
                "name": "custom-embedder-v2",
                "dimensions": 2048,
                "context_window": 4096,
                "batch_size": 32,
            },
            "preprocessing": {
                "normalize": True,
                "remove_stopwords": False,
                "tokenizer": "custom-tokenizer",
            },
        }

        complex_tools = [
            {
                "name": "advanced_calculator",
                "config": {"precision": "high", "mode": "scientific"},
            },
            {
                "name": "database_connector",
                "config": {"host": "localhost", "timeout": 30},
            },
        ]

        # Act
        agent = Agent(
            name="Complex JSON Agent",
            role="JSON Specialist",
            goal="Handle complex JSON configurations",
            embedder_config=complex_embedder_config,
            tools=complex_tools,
        )

        # Assert
        assert agent.embedder_config["provider"] == "custom"
        assert agent.embedder_config["model_config"]["dimensions"] == 2048
        assert agent.tools[0]["name"] == "advanced_calculator"
        assert agent.tools[1]["config"]["timeout"] == 30


class TestAgentEdgeCases:
    """Test edge cases and error scenarios for Agent."""

    def test_agent_with_empty_strings(self):
        """Test Agent with empty string values."""
        # Act
        agent = Agent(name="", role="", goal="", backstory="")

        # Assert
        assert agent.name == ""
        assert agent.role == ""
        assert agent.goal == ""
        assert agent.backstory == ""

    def test_agent_with_very_long_strings(self):
        """Test Agent with very long string values."""
        # Arrange
        long_name = "Agent " * 100  # 600 characters
        long_role = "Role " * 100  # 500 characters
        long_goal = "Goal " * 100  # 500 characters
        long_backstory = "Backstory " * 200  # 2000 characters

        # Act
        agent = Agent(
            name=long_name, role=long_role, goal=long_goal, backstory=long_backstory
        )

        # Assert
        assert len(agent.name) == 600
        assert len(agent.role) == 500
        assert len(agent.goal) == 500
        assert len(agent.backstory) == 2000

    def test_agent_extreme_execution_settings(self):
        """Test Agent with extreme execution settings."""
        # Act
        extreme_agent = Agent(
            name="Extreme Agent",
            role="Stress Tester",
            goal="Test extreme values",
            max_iter=0,  # Minimum
            max_rpm=0,  # Minimum
            max_execution_time=0,  # Minimum
            max_retry_limit=0,  # Minimum
        )

        # Assert
        assert extreme_agent.max_iter == 0
        assert extreme_agent.max_rpm == 0
        assert extreme_agent.max_execution_time == 0
        assert extreme_agent.max_retry_limit == 0

    def test_agent_common_use_cases(self):
        """Test Agent configurations for common use cases."""
        # Research Agent
        research_agent = Agent(
            name="Research Specialist",
            role="Senior Researcher",
            goal="Conduct comprehensive research on any topic",
            backstory="PhD in Information Sciences with 10 years of research experience",
            tools=["web_search", "academic_database", "citation_manager"],
            max_iter=50,
            verbose=True,
            memory=True,
        )

        # Code Assistant Agent
        code_agent = Agent(
            name="Code Assistant",
            role="Senior Software Engineer",
            goal="Help with coding tasks and code review",
            backstory="Full-stack developer with expertise in multiple programming languages",
            tools=["python_repl", "code_analyzer", "documentation_search"],
            allow_code_execution=True,
            code_execution_mode="docker",
            max_iter=30,
        )

        # Data Analysis Agent
        data_agent = Agent(
            name="Data Analyst",
            role="Data Science Expert",
            goal="Analyze data and provide insights",
            backstory="Statistics PhD with expertise in machine learning and data visualization",
            tools=["python_repl", "sql_query", "data_viz", "statistical_analysis"],
            allow_code_execution=True,
            max_execution_time=3600,
        )

        # Assert
        assert "Research" in research_agent.name
        assert research_agent.verbose is True
        assert "web_search" in research_agent.tools

        assert code_agent.allow_code_execution is True
        assert code_agent.code_execution_mode == "docker"
        assert "python_repl" in code_agent.tools

        assert data_agent.max_execution_time == 3600
        assert "statistical_analysis" in data_agent.tools
