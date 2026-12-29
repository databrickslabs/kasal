"""AgentUpdate and AgentLimitedUpdate partial-update validation."""

from src.schemas.agent import AgentLimitedUpdate, AgentUpdate


class TestAgentUpdate:
    """Test cases for AgentUpdate schema."""

    def test_agent_update_all_optional(self):
        """Test that all AgentUpdate fields are optional."""
        update = AgentUpdate()
        assert update.name is None
        assert update.role is None
        assert update.goal is None
        assert update.backstory is None
        assert update.llm is None
        assert update.tools is None
        assert update.function_calling_llm is None
        assert update.max_iter is None
        assert update.max_rpm is None
        assert update.max_execution_time is None
        assert update.verbose is None
        assert update.allow_delegation is None
        assert update.cache is None
        assert update.memory is None
        assert update.embedder_config is None
        assert update.system_template is None
        assert update.prompt_template is None
        assert update.response_template is None
        assert update.allow_code_execution is None
        assert update.code_execution_mode is None
        assert update.max_retry_limit is None
        assert update.use_system_prompt is None
        assert update.respect_context_window is None
        assert update.knowledge_sources is None
        assert update.inject_date is None
        assert update.date_format is None

    def test_agent_update_partial(self):
        """Test AgentUpdate with partial fields."""
        update_data = {"name": "Updated Agent", "llm": "gpt-4", "verbose": True}
        update = AgentUpdate(**update_data)
        assert update.name == "Updated Agent"
        assert update.llm == "gpt-4"
        assert update.verbose is True
        assert update.role is None
        assert update.goal is None
        assert update.backstory is None

    def test_agent_update_full(self):
        """Test AgentUpdate with all fields."""
        update_data = {
            "name": "Fully Updated Agent",
            "role": "updated_role",
            "goal": "Updated goal",
            "backstory": "Updated backstory",
            "llm": "claude-3",
            "tools": ["new_tool"],
            "function_calling_llm": "gpt-3.5-turbo",
            "max_iter": 60,
            "max_rpm": 200,
            "max_execution_time": 1800,
            "verbose": False,
            "allow_delegation": True,
            "cache": False,
            "memory": False,
            "embedder_config": {"updated": True},
            "system_template": "Updated system template",
            "prompt_template": "Updated prompt template",
            "response_template": "Updated response template",
            "allow_code_execution": True,
            "code_execution_mode": "restricted",
            "max_retry_limit": 7,
            "use_system_prompt": False,
            "respect_context_window": False,
            "knowledge_sources": [{"updated": "source"}],
            "inject_date": False,
            "date_format": "%d-%m-%Y",
        }
        update = AgentUpdate(**update_data)
        assert update.name == "Fully Updated Agent"
        assert update.role == "updated_role"
        assert update.goal == "Updated goal"
        assert update.backstory == "Updated backstory"
        assert update.llm == "claude-3"
        assert update.tools == ["new_tool"]
        assert update.function_calling_llm == "gpt-3.5-turbo"
        assert update.max_iter == 60
        assert update.max_rpm == 200
        assert update.max_execution_time == 1800
        assert update.verbose is False
        assert update.allow_delegation is True
        assert update.cache is False
        assert update.memory is False
        assert update.embedder_config == {"updated": True}
        assert update.system_template == "Updated system template"
        assert update.prompt_template == "Updated prompt template"
        assert update.response_template == "Updated response template"
        assert update.allow_code_execution is False  # Security: Always forced to False
        assert update.code_execution_mode == "restricted"
        assert update.max_retry_limit == 7
        assert update.use_system_prompt is False
        assert update.respect_context_window is False
        assert update.knowledge_sources == [{"updated": "source"}]
        assert update.inject_date is False
        assert update.date_format == "%d-%m-%Y"

    def test_agent_update_none_values(self):
        """Test AgentUpdate with explicit None values."""
        update_data = {
            "name": None,
            "role": None,
            "goal": None,
            "backstory": None,
            "llm": None,
            "tools": None,
        }
        update = AgentUpdate(**update_data)
        assert update.name is None
        assert update.role is None
        assert update.goal is None
        assert update.backstory is None
        assert update.llm is None
        assert update.tools is None

    def test_agent_update_empty_strings(self):
        """Test AgentUpdate with empty strings."""
        update_data = {"name": "", "role": "", "goal": "", "backstory": ""}
        update = AgentUpdate(**update_data)
        assert update.name == ""
        assert update.role == ""
        assert update.goal == ""
        assert update.backstory == ""


class TestAgentLimitedUpdate:
    """Test cases for AgentLimitedUpdate schema."""

    def test_agent_limited_update_all_optional(self):
        """Test that all AgentLimitedUpdate fields are optional."""
        update = AgentLimitedUpdate()
        assert update.name is None
        assert update.role is None
        assert update.goal is None
        assert update.backstory is None

    def test_agent_limited_update_partial(self):
        """Test AgentLimitedUpdate with partial fields."""
        update_data = {"name": "Limited Update Agent", "role": "limited_role"}
        update = AgentLimitedUpdate(**update_data)
        assert update.name == "Limited Update Agent"
        assert update.role == "limited_role"
        assert update.goal is None
        assert update.backstory is None

    def test_agent_limited_update_full(self):
        """Test AgentLimitedUpdate with all fields."""
        update_data = {
            "name": "Complete Limited Update",
            "role": "complete_role",
            "goal": "Complete goal",
            "backstory": "Complete backstory",
        }
        update = AgentLimitedUpdate(**update_data)
        assert update.name == "Complete Limited Update"
        assert update.role == "complete_role"
        assert update.goal == "Complete goal"
        assert update.backstory == "Complete backstory"

    def test_agent_limited_update_restricted_fields(self):
        """Test that AgentLimitedUpdate only has basic fields defined."""
        # Check that model only has the expected fields in model_fields
        expected_fields = {"name", "role", "goal", "backstory"}
        actual_fields = set(AgentLimitedUpdate.model_fields.keys())
        assert actual_fields == expected_fields

        # Test that it doesn't have configuration fields in its model definition
        config_fields = {
            "llm",
            "tools",
            "max_iter",
            "verbose",
            "cache",
            "memory",
            "inject_date",
            "date_format",
        }
        assert config_fields.isdisjoint(actual_fields)

        # Test that a limited update can be created successfully
        limited_update = AgentLimitedUpdate(
            name="Test", role="test", goal="test goal", backstory="test backstory"
        )
        assert limited_update.name == "Test"
        assert limited_update.role == "test"
        assert limited_update.goal == "test goal"
        assert limited_update.backstory == "test backstory"
