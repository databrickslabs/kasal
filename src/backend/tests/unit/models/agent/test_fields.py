"""Agent model: columns, defaults, keys, indexes, repr and generate_uuid."""

from datetime import datetime

from src.models.agent import Agent, generate_uuid
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestAgentFields:
    """Agent columns, defaults, constructor logic, keys, indexes and repr."""

    def test_agent_creation_minimal(self):
        """Test basic Agent model creation with minimal required fields."""
        # Arrange
        name = "Research Agent"
        role = "Senior Researcher"
        goal = "Conduct thorough research on given topics"

        # Act
        agent = Agent(name=name, role=role, goal=goal)

        # Assert
        assert agent.name == name
        assert agent.role == role
        assert agent.goal == goal
        assert agent.backstory is None
        # Note: SQLAlchemy defaults are applied when saved to database
        # __init__ method sets tools and knowledge_sources to empty lists
        assert agent.tools == []  # Set by __init__ method
        assert agent.knowledge_sources == []  # Set by __init__ method
        # Test column defaults are configured correctly
        assert Agent.__table__.columns["llm"].default.arg == DEFAULT_ENGINE_MODEL
        assert Agent.__table__.columns["max_iter"].default.arg == 25
        assert Agent.__table__.columns["verbose"].default.arg is False

    def test_agent_creation_with_all_fields(self):
        """Test Agent model creation with all fields populated."""
        # Arrange
        name = "Data Analysis Agent"
        role = "Data Analyst"
        goal = "Analyze data and provide insights"
        backstory = "Experienced in statistical analysis and data visualization"
        group_id = "analytics-team"
        created_by_email = "analyst@company.com"
        llm = "gpt-4"
        tools = ["python_repl", "sql_query", "data_viz"]
        function_calling_llm = "gpt-4-function-calling"
        max_iter = 50
        max_rpm = 10
        max_execution_time = 3600
        verbose = True
        allow_delegation = True
        cache = False
        memory = True
        embedder_config = {"model": "text-embedding-ada-002", "dimensions": 1536}
        system_template = "You are a data analyst agent"
        prompt_template = "Analyze the following data: {data}"
        response_template = "Analysis results: {results}"
        allow_code_execution = True
        code_execution_mode = "docker"
        max_retry_limit = 5
        use_system_prompt = True
        respect_context_window = False
        knowledge_sources = ["company_database", "market_research"]
        inject_date = True
        date_format = "%B %d, %Y"

        # Act
        agent = Agent(
            name=name,
            role=role,
            goal=goal,
            backstory=backstory,
            group_id=group_id,
            created_by_email=created_by_email,
            llm=llm,
            tools=tools,
            function_calling_llm=function_calling_llm,
            max_iter=max_iter,
            max_rpm=max_rpm,
            max_execution_time=max_execution_time,
            verbose=verbose,
            allow_delegation=allow_delegation,
            cache=cache,
            memory=memory,
            embedder_config=embedder_config,
            system_template=system_template,
            prompt_template=prompt_template,
            response_template=response_template,
            allow_code_execution=allow_code_execution,
            code_execution_mode=code_execution_mode,
            max_retry_limit=max_retry_limit,
            use_system_prompt=use_system_prompt,
            respect_context_window=respect_context_window,
            knowledge_sources=knowledge_sources,
            inject_date=inject_date,
            date_format=date_format,
        )

        # Assert
        assert agent.name == name
        assert agent.role == role
        assert agent.goal == goal
        assert agent.backstory == backstory
        assert agent.group_id == group_id
        assert agent.created_by_email == created_by_email
        assert agent.llm == llm
        assert agent.tools == tools
        assert agent.function_calling_llm == function_calling_llm
        assert agent.max_iter == max_iter
        assert agent.max_rpm == max_rpm
        assert agent.max_execution_time == max_execution_time
        assert agent.verbose == verbose
        assert agent.allow_delegation == allow_delegation
        assert agent.cache == cache
        assert agent.memory == memory
        assert agent.embedder_config == embedder_config
        assert agent.system_template == system_template
        assert agent.prompt_template == prompt_template
        assert agent.response_template == response_template
        assert agent.allow_code_execution == allow_code_execution
        assert agent.code_execution_mode == code_execution_mode
        assert agent.max_retry_limit == max_retry_limit
        assert agent.use_system_prompt == use_system_prompt
        assert agent.respect_context_window == respect_context_window
        assert agent.knowledge_sources == knowledge_sources
        assert agent.inject_date == inject_date
        assert agent.date_format == date_format

    def test_agent_defaults(self):
        """Test Agent model with default values."""
        # Arrange & Act
        agent = Agent(name="Test Agent", role="Test Role", goal="Test Goal")

        # Assert
        # Note: SQLAlchemy defaults are applied when saved to database
        # Test that __init__ method sets lists to empty when None
        assert agent.tools == []
        assert agent.knowledge_sources == []
        # Test column defaults are configured correctly
        assert Agent.__table__.columns["llm"].default.arg == DEFAULT_ENGINE_MODEL
        assert Agent.__table__.columns["max_iter"].default.arg == 25
        assert Agent.__table__.columns["verbose"].default.arg is False
        assert Agent.__table__.columns["allow_delegation"].default.arg is False
        assert Agent.__table__.columns["cache"].default.arg is True
        assert Agent.__table__.columns["memory"].default.arg is True
        assert Agent.__table__.columns["allow_code_execution"].default.arg is False
        assert Agent.__table__.columns["code_execution_mode"].default.arg == "safe"
        assert Agent.__table__.columns["max_retry_limit"].default.arg == 2
        assert Agent.__table__.columns["use_system_prompt"].default.arg is True
        assert Agent.__table__.columns["respect_context_window"].default.arg is True
        # Test inject_date default value
        assert Agent.__table__.columns["inject_date"].default.arg is True

    def test_agent_init_method_logic(self):
        """Test the custom __init__ method logic."""
        # Test 1: When tools is None
        agent1 = Agent(name="Agent 1", role="Role 1", goal="Goal 1", tools=None)
        assert agent1.tools == []

        # Test 2: When knowledge_sources is None
        agent2 = Agent(
            name="Agent 2", role="Role 2", goal="Goal 2", knowledge_sources=None
        )
        assert agent2.knowledge_sources == []

        # Test 3: When tools and knowledge_sources are provided
        agent3 = Agent(
            name="Agent 3",
            role="Role 3",
            goal="Goal 3",
            tools=["tool1", "tool2"],
            knowledge_sources=["source1"],
        )
        assert agent3.tools == ["tool1", "tool2"]
        assert agent3.knowledge_sources == ["source1"]

    def test_agent_table_name(self):
        """Test that the table name is correctly set."""
        # Act & Assert
        assert Agent.__tablename__ == "agents"

    def test_agent_primary_key_generation(self):
        """Test that primary key uses UUID generation."""
        # Act
        Agent(name="UUID Test", role="Test Role", goal="Test UUID generation")

        # Note: The actual UUID is generated when saved to database
        # Here we just test that the default function is set correctly
        # Check that the default is a callable (the generate_uuid function)
        assert callable(Agent.__table__.columns["id"].default.arg)
        assert Agent.__table__.columns["id"].default.arg.__name__ == "generate_uuid"

    def test_agent_indexes(self):
        """Test that the model has the expected database indexes."""
        # Act
        columns = Agent.__table__.columns

        # Assert - Check that group_id has index
        group_id_column = columns["group_id"]
        assert group_id_column.index is True

    def test_agent_column_types_and_constraints(self):
        """Test that columns have correct data types and constraints."""
        # Act
        columns = Agent.__table__.columns

        # Assert required fields
        assert columns["name"].nullable is False
        assert columns["role"].nullable is False
        assert columns["goal"].nullable is False

        # Assert optional fields
        assert columns["backstory"].nullable is True
        assert columns["group_id"].nullable is True
        assert columns["created_by_email"].nullable is True

        # Assert JSON columns
        assert "JSON" in str(columns["tools"].type)
        assert "JSON" in str(columns["embedder_config"].type)
        assert "JSON" in str(columns["knowledge_sources"].type)

        # Assert Boolean columns
        assert "BOOLEAN" in str(columns["verbose"].type)
        assert "BOOLEAN" in str(columns["allow_delegation"].type)
        assert "BOOLEAN" in str(columns["cache"].type)
        assert "BOOLEAN" in str(columns["memory"].type)

    def test_agent_timestamp_behavior(self):
        """Test timestamp behavior in Agent."""
        # Arrange
        datetime.utcnow()

        # Act
        Agent(name="Timestamp Test", role="Time Keeper", goal="Test timestamps")

        datetime.utcnow()

        # Assert
        # Note: created_at and updated_at are set by database defaults
        # Here we just verify the column configurations
        created_at_column = Agent.__table__.columns["created_at"]
        updated_at_column = Agent.__table__.columns["updated_at"]

        assert created_at_column.default is not None
        assert updated_at_column.default is not None
        assert updated_at_column.onupdate is not None

    def test_agent_repr(self):
        """Test string representation of Agent model."""
        # Arrange
        agent = Agent(
            name="Repr Test Agent", role="Test Role", goal="Test representation"
        )

        # Act
        repr_str = repr(agent)

        # Assert
        assert "Agent" in repr_str


class TestGenerateUuid:
    """Test cases for generate_uuid function."""

    def test_generate_uuid_function(self):
        """Test the generate_uuid function."""
        # Act
        uuid1 = generate_uuid()
        uuid2 = generate_uuid()

        # Assert
        assert uuid1 is not None
        assert uuid2 is not None
        assert uuid1 != uuid2
        assert isinstance(uuid1, str)
        assert isinstance(uuid2, str)
        assert len(uuid1) == 36  # Standard UUID length
        assert len(uuid2) == 36

    def test_generate_uuid_uniqueness(self):
        """Test that generate_uuid generates unique IDs."""
        # Act
        uuids = [generate_uuid() for _ in range(100)]

        # Assert
        assert len(set(uuids)) == 100  # All UUIDs should be unique
