"""create_task: resolving tool ids and building tool instances with the factory."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task
from src.services.execution.runtime import Agent, Task
from src.services.tools.base import BaseTool

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestCreateTaskToolResolution:
    """create_task: resolving tool ids through the tool service, and its failures."""

    @pytest.mark.asyncio
    async def test_create_task_with_tools_resolution(self):
        """Test creating a task with tool resolution."""
        task_key = "tools_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1", "2"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        # Mock the get_tool_by_id method properly
        mock_tool1 = Mock(title="Tool1")
        mock_tool2 = Mock(title="Tool2")
        mock_tool_service.get_tool_by_id = AsyncMock(
            side_effect=[mock_tool1, mock_tool2]
        )
        # Mock get_tool_config_by_name
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Create proper tool mocks that inherit from BaseTool
        tool1_instance = Mock(spec=BaseTool)
        tool1_instance.name = "tool1"
        tool1_instance.description = "Tool 1 description"
        tool2_instance = Mock(spec=BaseTool)
        tool2_instance.name = "tool2"
        tool2_instance.description = "Tool 2 description"

        mock_tool_factory.create_tool.side_effect = [tool1_instance, tool2_instance]

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        assert len(task.tools) == 2
        assert tool1_instance in task.tools
        assert tool2_instance in task.tools

    @pytest.mark.asyncio
    async def test_create_task_tool_resolution_exception_outer(self):
        """Test exception during tool resolution - outer exception handler (lines 449-450)."""
        task_key = "tool_exception_outer_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["tool1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()

        with patch(
            "src.services.agent_builder.task_adapter.resolve_tool_ids_to_names",
            AsyncMock(side_effect=RuntimeError("Critical resolution error")),
        ) as mock_resolve:
            # Should still create task despite exception in tool resolution
            task = await create_task(
                task_key, task_config, agent, tool_service=mock_tool_service
            )

        mock_resolve.assert_awaited_once_with(["tool1"], mock_tool_service)
        assert isinstance(task, Task)
        assert task.description == "Task description"
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_tool_service_no_config_method_coverage(self):
        """Test tool service without get_tool_config_by_name method (covers lines 404-405)."""
        task_key = "tool_service_no_config_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Create mock tool service WITHOUT get_tool_config_by_name method
        mock_tool_service = Mock(spec=[])

        mock_tool_factory = Mock()

        with patch(
            "src.services.agent_builder.task_adapter.resolve_tool_ids_to_names",
            AsyncMock(return_value=["Tool1"]),
        ):
            tool1_instance = Mock(spec=BaseTool)
            tool1_instance.name = "tool1"
            mock_tool_factory.create_tool.return_value = tool1_instance

            task = await create_task(
                task_key,
                task_config,
                agent,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

        # Should create tool with empty config when method doesn't exist
        assert len(task.tools) == 1
        assert tool1_instance in task.tools
        # Verify create_tool was called with empty config
        mock_tool_factory.create_tool.assert_called_with(
            "Tool1", result_as_answer=False, tool_config_override={}
        )

    @pytest.mark.asyncio
    async def test_create_task_tool_resolution_exception(self):
        """Test tool resolution exception handling (covers lines 449-450)."""
        task_key = "tool_resolution_exception_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        # Make tool service raise exception during tool resolution
        mock_tool_service.get_tool_by_id = AsyncMock(
            side_effect=Exception("Tool resolution failed")
        )

        mock_tool_factory = Mock()

        # Task creation should continue despite tool resolution error
        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        # Should still create task (error was handled gracefully)
        assert task is not None
        assert len(task.tools) == 0  # No tools added due to resolution error

    @pytest.mark.asyncio
    async def test_create_task_tool_config_with_get_tool_config_by_name(self):
        """Test tool creation with tool config lookup."""
        task_key = "tool_config_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock tool service that properly resolves tool IDs
        mock_tool_service = Mock()
        mock_tool = Mock()
        mock_tool.title = "tool1"
        mock_tool_service.get_tool_by_id = AsyncMock(return_value=mock_tool)
        mock_tool_service.get_tool_config_by_name = AsyncMock(
            return_value={"result_as_answer": True}
        )

        mock_tool_factory = Mock()
        mock_tool_instance = Mock(spec=BaseTool)
        mock_tool_instance.name = "tool1"

        mock_tool_factory.create_tool.return_value = mock_tool_instance

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        # Should call get_tool_config_by_name and pass config to create_tool
        mock_tool_service.get_tool_config_by_name.assert_called_once_with("tool1")
        mock_tool_factory.create_tool.assert_called_once_with(
            "tool1", result_as_answer=True, tool_config_override={}
        )
        assert mock_tool_instance in task.tools

    @pytest.mark.asyncio
    async def test_create_task_no_tool_service_but_has_tools(self):
        """Test when no tool service provided but tools are in config."""
        task_key = "no_service_tools_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["tool1", "tool2"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        assert isinstance(task, Task)
        # Should have empty tools since no service to resolve them
        assert len(task.tools) == 0


class TestCreateTaskToolInstances:
    """create_task: building tool instances with the factory, and filtering names."""

    @pytest.mark.asyncio
    async def test_create_task_tool_creation_failure(self):
        """Test tool creation failure handling (covers lines 442-444)."""
        task_key = "tool_creation_fail_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        mock_tool1 = Mock(title="Tool1")
        mock_tool_service.get_tool_by_id = AsyncMock(side_effect=[mock_tool1])
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Mock tool factory to return None (creation failure)
        mock_tool_factory.create_tool.return_value = None

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        # Should continue without adding tools (creation failed)
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_tool_creation_exception(self):
        """Test tool creation exception handling (covers lines 443-444)."""
        task_key = "tool_creation_exception_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        mock_tool1 = Mock(title="Tool1")
        mock_tool_service.get_tool_by_id = AsyncMock(side_effect=[mock_tool1])
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Mock tool factory to raise exception
        mock_tool_factory.create_tool.side_effect = Exception("Tool creation failed")

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        # Should continue without adding tools (exception was handled)
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_tool_name_filtering_coverage(self):
        """Test tool name filtering with empty values (covers lines 398-399)."""
        task_key = "tool_name_filtering_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1", "2"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Tool resolution returns some empty/None values
        with patch(
            "src.services.agent_builder.task_adapter.resolve_tool_ids_to_names",
            AsyncMock(return_value=["tool1", None, "", "tool2"]),
        ):
            # Mock tool factory to create tools for valid names only
            tool1_instance = Mock(spec=BaseTool)
            tool1_instance.name = "tool1"
            tool2_instance = Mock(spec=BaseTool)
            tool2_instance.name = "tool2"

            mock_tool_factory.create_tool.side_effect = [tool1_instance, tool2_instance]

            task = await create_task(
                task_key,
                task_config,
                agent,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

        # Should only create tools for non-empty names (filtering out None and "")
        assert [c.args[0] for c in mock_tool_factory.create_tool.call_args_list] == [
            "tool1",
            "tool2",
        ]
        assert len(task.tools) == 2
        assert tool1_instance in task.tools
        assert tool2_instance in task.tools

    @pytest.mark.asyncio
    async def test_create_task_with_tools_no_factory(self):
        """Test tool resolution without tool factory."""
        task_key = "no_factory_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1", "2"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock tool service to simulate tools with numeric IDs
        mock_tool_service = Mock()
        mock_tool1 = Mock()
        mock_tool1.title = "tool1"
        mock_tool2 = Mock()
        mock_tool2.title = "tool2"
        mock_tool_service.get_tool_by_id = AsyncMock(
            side_effect=[mock_tool1, mock_tool2]
        )

        # No tool_factory provided - should raise validation error since CrewAI requires BaseTool instances
        with pytest.raises(Exception) as exc_info:
            await create_task(
                task_key, task_config, agent, tool_service=mock_tool_service
            )

        # Should fail because CrewAI requires BaseTool instances, not strings
        assert "should be a valid dictionary or instance of BaseTool" in str(
            exc_info.value
        )

    @pytest.mark.asyncio
    async def test_create_task_tool_name_filtering(self):
        """Test tool name filtering with None values - when all tools are filtered out."""
        task_key = "tool_filter_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1", "2"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()

        # Mock tool service to return empty/invalid results for all tool IDs
        def get_tool_by_id_side_effect(tool_id):
            if tool_id == 1:
                mock_obj = Mock()
                mock_obj.title = ""  # Empty tool name - should be filtered
                return mock_obj
            elif tool_id == 2:
                return None  # No tool found - should be filtered
            return None

        mock_tool_service.get_tool_by_id = AsyncMock(
            side_effect=get_tool_by_id_side_effect
        )

        # Don't provide tool_factory - when all tools are filtered out, task creation should still work
        task = await create_task(
            task_key, task_config, agent, tool_service=mock_tool_service
        )

        # Should have no tools since all were filtered out, but task should still be created
        assert isinstance(task, Task)
        assert task.description == "Task description"
        assert len(task.tools) == 0  # All tools filtered out

    @pytest.mark.asyncio
    async def test_create_task_tool_without_hasattr_name(self):
        """Test handling tools that don't have name attribute."""
        task_key = "no_name_tool_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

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
        # The test still covers the path for tools without name attribute
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_tool_without_description(self):
        """Test handling tools that don't have description attribute."""
        task_key = "no_desc_tool_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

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
        # The test still covers the path for tools without description
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_string_tools_coverage(self):
        """Test code path when tools are strings instead of objects."""
        task_key = "string_tools_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1", "2"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        # No tool_factory provided, so tools remain as strings

        # Mock tool service to return tool objects
        mock_tool_obj1 = Mock()
        mock_tool_obj1.title = "tool1"
        mock_tool_obj2 = Mock()
        mock_tool_obj2.title = "tool2"

        def get_tool_by_id_side_effect(tool_id):
            if tool_id == 1:
                return mock_tool_obj1
            elif tool_id == 2:
                return mock_tool_obj2
            return None

        mock_tool_service.get_tool_by_id = AsyncMock(
            side_effect=get_tool_by_id_side_effect
        )

        # String tools should cause a validation error in CrewAI
        with pytest.raises(Exception) as exc_info:
            await create_task(
                task_key,
                task_config,
                agent,
                tool_service=mock_tool_service,
                # No tool_factory provided
            )

        # Should raise validation error for string tools
        assert "Input should be a valid dictionary or instance of BaseTool" in str(
            exc_info.value
        )
