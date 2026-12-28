"""create_task: the basic task, its optional fields and error paths; is_data_missing."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task, is_data_missing
from src.services.execution.runtime import Agent, Task, TaskOutput
from tests.unit.helpers.harness_double import patch_build

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestIsDataMissing:
    """Test cases for is_data_missing function."""

    def test_is_data_missing_no_pydantic_attribute(self):
        """Test when output has no pydantic attribute."""
        output = Mock(spec=["__class__"])  # Minimal spec without pydantic attribute
        output.__class__ = TaskOutput

        result = is_data_missing(output)

        assert result is True

    def test_is_data_missing_less_than_10_events(self):
        """Test when output has less than 10 events."""
        output = Mock(spec=TaskOutput)
        output.pydantic = Mock()
        output.pydantic.events = ["event1", "event2", "event3"]

        result = is_data_missing(output)

        assert result is True

    def test_is_data_missing_exactly_10_events(self):
        """Test when output has exactly 10 events."""
        output = Mock(spec=TaskOutput)
        output.pydantic = Mock()
        output.pydantic.events = [f"event{i}" for i in range(10)]

        result = is_data_missing(output)

        assert result is False

    def test_is_data_missing_more_than_10_events(self):
        """Test when output has more than 10 events."""
        output = Mock(spec=TaskOutput)
        output.pydantic = Mock()
        output.pydantic.events = [f"event{i}" for i in range(15)]

        result = is_data_missing(output)

        assert result is False


class TestCreateTaskBasics:
    """create_task: the basic task, its optional fields, callbacks and error paths."""

    @pytest.mark.asyncio
    async def test_create_task_basic(self):
        """Test creating a basic task without tools."""
        task_key = "test_task"
        task_config = {
            "description": "Test task description",
            "expected_output": "Test expected output",
            "async_execution": False,
            "retry_on_fail": True,
            "max_retries": 2,
            "markdown": False,
        }
        # Create a real Agent instance for proper validation
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert isinstance(task, Task)
        assert task.description == "Test task description"
        assert task.expected_output == "Test expected output"
        assert task.agent == agent

    @pytest.mark.asyncio
    async def test_create_task_with_markdown(self):
        """Test creating a task with markdown enabled."""
        task_key = "markdown_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "markdown": True,
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert "markdown syntax" in task.description
        assert "formatted in markdown" in task.expected_output

    @pytest.mark.asyncio
    async def test_create_task_ignores_output_file_enabled(self):
        """Test that output_file_enabled in config does not produce output files."""
        task_key = "output_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_file_enabled": True,
            "output_filename": "custom_output.md",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert task.output_file is None

    @pytest.mark.asyncio
    async def test_create_task_ignores_direct_output_file(self):
        """Test that output_file in config is not passed to CrewAI Task."""
        task_key = "direct_output_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_file": "/direct/path/output.txt",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert task.output_file is None

    @pytest.mark.asyncio
    async def test_create_task_with_optional_fields(self):
        """Test creating a task with optional configuration fields."""
        task_key = "optional_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "async_execution": True,
            "human_input": True,
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert task.async_execution
        assert task.human_input

    @pytest.mark.asyncio
    async def test_create_task_error_handling(self):
        """Test error handling during task creation."""
        task_key = "error_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        with (
            patch_build(
                "src.services.agent_builder.task_adapter",
                "task",
                side_effect=Exception("Task creation failed"),
            ),
        ):

            with pytest.raises(Exception, match="Task creation failed"):
                await create_task(task_key, task_config, agent)

    @pytest.mark.asyncio
    async def test_create_task_with_existing_callback(self):
        """Test creating a task with existing callback configuration."""
        existing_callback = Mock()
        task_key = "callback_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "callback": existing_callback,
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert task.callback == existing_callback

    @pytest.mark.asyncio
    async def test_create_task_output_file_config_ignored(self):
        """Test that output_file in config is ignored and no directories are created."""
        task_key = "dir_error_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_file": "/invalid/path/output.txt",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert isinstance(task, Task)
        assert task.output_file is None

    @pytest.mark.asyncio
    async def test_create_task_uow_initialize_path_coverage(self):
        """Test that output_pydantic resolves through SchemaService."""
        task_key = "uow_init_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "TestSchema",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock schema
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        }

        with (patch("src.services.catalog.schemas.SchemaService") as mock_task_uow,):

            # SchemaService is a plain class, not an async context manager
            mock_service = AsyncMock()
            mock_service.get_schema_by_name.return_value = mock_schema
            mock_task_uow.return_value = mock_service

            task = await create_task(task_key, task_config, agent)

            assert isinstance(task, Task)
            assert task.description == "Task description"
            assert (
                task.output_pydantic is not None
            )  # Should have resolved the Pydantic model

    @pytest.mark.asyncio
    async def test_create_task_nullable_field_coverage(self):
        """Test nullable field handling in Pydantic model creation."""
        task_key = "nullable_field_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "NullableTestSchema",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock schema with nullable field that's also required (edge case)
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {
                "required_nullable": {"type": "string", "nullable": True},
                "optional_nullable": {"type": "integer", "nullable": True},
            },
            "required": ["required_nullable"],
        }

        with (patch("src.services.catalog.schemas.SchemaService") as mock_task_uow,):

            # SchemaService is a plain class, not an async context manager
            mock_service = AsyncMock()
            mock_service.get_schema_by_name.return_value = mock_schema
            mock_task_uow.return_value = mock_service

            task = await create_task(task_key, task_config, agent)

            assert task.output_pydantic is not None
            assert isinstance(task, Task)

    @pytest.mark.asyncio
    async def test_create_task_logger_path_coverage(self):
        """Test various logger paths for complete coverage."""
        task_key = "logger_coverage_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )
        # Agent name and role will be accessed via getattr in the implementation
        # No need to set agent.name as it doesn't exist in the Agent model

        mock_tool_service = Mock()

        # Mock tool service to return empty tool name (will be filtered out)
        mock_tool_obj = Mock()
        mock_tool_obj.title = ""  # Empty tool name - should be filtered
        mock_tool_service.get_tool_by_id = AsyncMock(return_value=mock_tool_obj)

        # Don't use tool_factory to avoid Mock await issues
        task = await create_task(
            task_key, task_config, agent, tool_service=mock_tool_service
        )

        assert isinstance(task, Task)
        # Tool should be filtered out due to empty name
        # The test still covers the logger path we're testing for
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_finally_block_coverage(self):
        """Test finally block coverage in get_pydantic_class_from_name."""
        task_key = "finally_block_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "TestSchema",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock schema
        mock_schema = Mock()
        mock_schema.schema_definition = {
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        }

        with (patch("src.services.catalog.schemas.SchemaService") as mock_sync_uow,):

            mock_uow = Mock()
            mock_uow._initialized = True
            mock_uow.get_schema_by_name_sync.return_value = mock_schema
            mock_sync_uow.get_instance.return_value = mock_uow

            task = await create_task(task_key, task_config, agent)

            assert isinstance(task, Task)
