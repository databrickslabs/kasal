"""Crew generation, streaming and save-from-conversation schemas."""

import pytest
from pydantic import ValidationError

from src.schemas.crew import (
    Agent,
    CrewCreate,
    CrewCreationResponse,
    CrewFromConversationRequest,
    CrewGenerationRequest,
    CrewStreamingRequest,
    CrewStreamingResponse,
    CrewUpdate,
    Node,
    NodeData,
    Position,
    Task,
)
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestCrewGenerationRequest:
    """Test cases for CrewGenerationRequest schema."""

    def test_valid_crew_generation_request_minimal(self):
        """Test CrewGenerationRequest with minimal required fields."""
        request = CrewGenerationRequest(prompt="Create a data analysis crew")
        assert request.prompt == "Create a data analysis crew"
        assert request.model is None
        assert request.tools == []
        assert request.api_key is None

    def test_valid_crew_generation_request_full(self):
        """Test CrewGenerationRequest with all fields."""
        request = CrewGenerationRequest(
            prompt="Create a comprehensive data analysis crew",
            model="gpt-4",
            tools=["pandas", "numpy", "matplotlib"],
            api_key="sk-test-key",
        )
        assert request.prompt == "Create a comprehensive data analysis crew"
        assert request.model == "gpt-4"
        assert request.tools == ["pandas", "numpy", "matplotlib"]
        assert request.api_key == "sk-test-key"

    def test_crew_generation_request_missing_prompt(self):
        """Test CrewGenerationRequest validation with missing prompt."""
        with pytest.raises(ValidationError) as exc_info:
            CrewGenerationRequest()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "prompt" in missing_fields


class TestAgent:
    """Test cases for Agent schema."""

    def test_valid_agent_minimal(self):
        """Test Agent with minimal required fields."""
        agent = Agent(
            name="Data Analyst",
            role="analyst",
            goal="Analyze data",
            backstory="Expert analyst",
        )
        assert agent.name == "Data Analyst"
        assert agent.role == "analyst"
        assert agent.goal == "Analyze data"
        assert agent.backstory == "Expert analyst"
        assert agent.id is None
        assert agent.tools == []
        assert agent.llm == DEFAULT_ENGINE_MODEL
        assert agent.max_iter == 25
        assert agent.verbose is False
        assert agent.allow_delegation is False
        assert agent.cache is True

    def test_valid_agent_full(self):
        """Test Agent with all fields."""
        agent = Agent(
            id="agent-123",
            name="Senior Data Analyst",
            role="senior_analyst",
            goal="Perform advanced data analysis",
            backstory="10 years of experience in data analysis",
            tools=["pandas", "numpy", "scipy"],
            llm="gpt-4",
            function_calling_llm="gpt-3.5-turbo",
            max_iter=50,
            max_rpm=200,
            max_execution_time=1200,
            verbose=True,
            allow_delegation=True,
            cache=False,
            system_template="Custom system template",
            prompt_template="Custom prompt template",
            response_template="Custom response template",
            allow_code_execution=True,
            code_execution_mode="unsafe",
            max_retry_limit=5,
            use_system_prompt=False,
            respect_context_window=False,
        )
        assert agent.id == "agent-123"
        assert agent.name == "Senior Data Analyst"
        assert agent.role == "senior_analyst"
        assert agent.goal == "Perform advanced data analysis"
        assert agent.backstory == "10 years of experience in data analysis"
        assert agent.tools == ["pandas", "numpy", "scipy"]
        assert agent.llm == "gpt-4"
        assert agent.function_calling_llm == "gpt-3.5-turbo"
        assert agent.max_iter == 50
        assert agent.max_rpm == 200
        assert agent.max_execution_time == 1200
        assert agent.verbose is True
        assert agent.allow_delegation is True
        assert agent.cache is False
        assert agent.system_template == "Custom system template"
        assert agent.prompt_template == "Custom prompt template"
        assert agent.response_template == "Custom response template"
        assert agent.allow_code_execution is True
        assert agent.code_execution_mode == "unsafe"
        assert agent.max_retry_limit == 5
        assert agent.use_system_prompt is False
        assert agent.respect_context_window is False

    def test_agent_missing_required_fields(self):
        """Test Agent validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            Agent(name="Test Agent")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "role" in missing_fields
        assert "goal" in missing_fields
        assert "backstory" in missing_fields


class TestTask:
    """Test cases for Task schema."""

    def test_valid_task_minimal(self):
        """Test Task with minimal required fields."""
        task = Task(name="Data Analysis", description="Analyze the dataset")
        assert task.name == "Data Analysis"
        assert task.description == "Analyze the dataset"
        assert task.id is None
        assert task.expected_output is None
        assert task.tools == []
        assert task.assigned_agent is None
        assert task.async_execution is False
        assert task.context == []
        assert task.config == {}
        assert task.output_json is None
        assert task.output_pydantic is None
        assert task.output_file is None
        assert task.output is None
        assert task.callback is None
        assert task.human_input is False
        assert task.converter_cls is None
        assert task.markdown is False

    def test_valid_task_full(self):
        """Test Task with all fields."""
        task = Task(
            id="task-123",
            name="Advanced Data Analysis",
            description="Perform comprehensive data analysis",
            expected_output="Detailed analysis report",
            tools=["pandas", "numpy", "matplotlib"],
            assigned_agent="agent-456",
            async_execution=True,
            context=["task-001", "task-002"],
            config={"timeout": 300, "retries": 3},
            output_json=True,
            output_pydantic="AnalysisResult",
            output_file="analysis_report.pdf",
            output="analysis_results",
            callback="on_analysis_complete",
            human_input=True,
            converter_cls="AnalysisConverter",
            markdown=True,
        )
        assert task.id == "task-123"
        assert task.name == "Advanced Data Analysis"
        assert task.description == "Perform comprehensive data analysis"
        assert task.expected_output == "Detailed analysis report"
        assert task.tools == ["pandas", "numpy", "matplotlib"]
        assert task.assigned_agent == "agent-456"
        assert task.async_execution is True
        assert task.context == ["task-001", "task-002"]
        assert task.config == {"timeout": 300, "retries": 3}
        assert task.output_json is True
        assert task.output_pydantic == "AnalysisResult"
        assert task.output_file == "analysis_report.pdf"
        assert task.output == "analysis_results"
        assert task.callback == "on_analysis_complete"
        assert task.human_input is True
        assert task.converter_cls == "AnalysisConverter"
        assert task.markdown is True

    def test_task_missing_required_fields(self):
        """Test Task validation with missing required fields."""
        with pytest.raises(ValidationError) as exc_info:
            Task(name="Test Task")

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "description" in missing_fields


class TestCrewCreationResponse:
    """Test cases for CrewCreationResponse schema."""

    def test_valid_crew_creation_response(self):
        """Test CrewCreationResponse with created entities."""
        mock_agents = [{"id": 1, "name": "Agent 1"}, {"id": 2, "name": "Agent 2"}]
        mock_tasks = [{"id": 1, "name": "Task 1"}, {"id": 2, "name": "Task 2"}]

        response = CrewCreationResponse(agents=mock_agents, tasks=mock_tasks)
        assert len(response.agents) == 2
        assert len(response.tasks) == 2
        assert response.agents[0]["id"] == 1
        assert response.tasks[0]["name"] == "Task 1"

    def test_crew_creation_response_config(self):
        """Test CrewCreationResponse model configuration."""
        assert hasattr(CrewCreationResponse, "model_config")
        assert CrewCreationResponse.model_config["from_attributes"] is True

    def test_crew_creation_response_missing_fields(self):
        """Test CrewCreationResponse validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            CrewCreationResponse(agents=[])

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "tasks" in missing_fields


class TestSchemaIntegration:
    """Integration tests for crew schema interactions."""

    def test_crew_update_workflow(self):
        """Test crew update workflow with partial updates."""
        # Create initial crew
        crew_create = CrewCreate(
            name="Initial Crew", agent_ids=["agent-1"], task_ids=["task-1"]
        )

        # Update crew with additional agents and tasks
        position = Position(x=200, y=200)
        new_node = Node(
            id="node-2",
            type="agent",
            position=position,
            data=NodeData(label="New Agent", role="new_role", agentId="agent-2"),
        )

        crew_update = CrewUpdate(
            name="Updated Crew",
            agent_ids=["agent-1", "agent-2"],
            task_ids=["task-1", "task-2"],
            nodes=[new_node],
        )

        # Verify update
        assert crew_create.name == "Initial Crew"
        assert len(crew_create.agent_ids) == 1
        assert crew_update.name == "Updated Crew"
        assert len(crew_update.agent_ids) == 2
        assert len(crew_update.nodes) == 1
        assert crew_update.nodes[0].data.label == "New Agent"


class TestCrewStreamingRequest:
    """Test cases for CrewStreamingRequest schema."""

    def test_crew_streaming_request_valid(self):
        """Test CrewStreamingRequest with prompt and optional model/tools."""
        request = CrewStreamingRequest(
            prompt="Build a marketing analysis crew",
            model="gpt-4",
            tools=["SerperDevTool", "ScrapeWebsiteTool"],
        )
        assert request.prompt == "Build a marketing analysis crew"
        assert request.model == "gpt-4"
        assert request.tools == ["SerperDevTool", "ScrapeWebsiteTool"]

    def test_crew_streaming_request_prompt_required(self):
        """Test CrewStreamingRequest raises ValidationError without prompt."""
        with pytest.raises(ValidationError) as exc_info:
            CrewStreamingRequest()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "prompt" in missing_fields

    def test_crew_streaming_request_optional_fields(self):
        """Test CrewStreamingRequest defaults: model=None, tools=[]."""
        request = CrewStreamingRequest(prompt="Simple crew request")
        assert request.model is None
        assert request.tools == []

    def test_crew_streaming_request_empty_tools(self):
        """Test CrewStreamingRequest with explicitly empty tools list."""
        request = CrewStreamingRequest(prompt="Crew with no tools", tools=[])
        assert request.tools == []


class TestCrewStreamingResponse:
    """Test cases for CrewStreamingResponse schema."""

    def test_crew_streaming_response_generation_id(self):
        """Test CrewStreamingResponse validates generation_id field."""
        response = CrewStreamingResponse(generation_id="gen-abc-123")
        assert response.generation_id == "gen-abc-123"

    def test_crew_streaming_response_missing_generation_id(self):
        """Test CrewStreamingResponse raises ValidationError without generation_id."""
        with pytest.raises(ValidationError) as exc_info:
            CrewStreamingResponse()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "generation_id" in missing_fields

    def test_crew_streaming_response_uuid_style_id(self):
        """Test CrewStreamingResponse with UUID-style generation_id."""
        response = CrewStreamingResponse(
            generation_id="550e8400-e29b-41d4-a716-446655440000"
        )
        assert response.generation_id == "550e8400-e29b-41d4-a716-446655440000"


class TestCrewFromConversationRequest:
    """Test cases for CrewFromConversationRequest schema (answer-mode save)."""

    def test_valid_minimal(self):
        """session_id alone is valid; model defaults to None."""
        req = CrewFromConversationRequest(session_id="sess-1")
        assert req.session_id == "sess-1"
        assert req.model is None

    def test_with_model_override(self):
        req = CrewFromConversationRequest(session_id="sess-1", model="databricks-gpt-5")
        assert req.model == "databricks-gpt-5"

    def test_session_id_is_required(self):
        """Omitting session_id is a validation error."""
        with pytest.raises(ValidationError):
            CrewFromConversationRequest()
