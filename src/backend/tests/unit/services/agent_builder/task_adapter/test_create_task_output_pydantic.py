"""create_task resolving output_pydantic schemas into model classes."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task
from tests.unit.helpers.harness_double import patch_build

from .create_task_support import CreateTaskCase


class TestCreateTaskOutputPydantic(CreateTaskCase):
    """create_task resolves output_pydantic schemas into model classes."""

    @pytest.mark.asyncio
    async def test_create_task_with_output_pydantic(self, mock_agent, mock_tools_list):
        """Test task creation with Pydantic output"""
        task_config = {
            "description": "Test task",
            "expected_output": "Pydantic output",
            "output_pydantic": "TestOutputModel",
        }

        mock_pydantic_class = MagicMock()
        mock_pydantic_class.__name__ = "TestOutputModel"

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_class,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Mock async function to return a coroutine
            async def mock_get_pydantic_class(name):
                return mock_pydantic_class

            mock_get_class.side_effect = mock_get_pydantic_class
            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance
            mock_get_class.assert_called_once_with("TestOutputModel")

            # Verify output_pydantic was set
            call_args = mock_task_class.call_args
            assert call_args[1]["output_pydantic"] == mock_pydantic_class

    @pytest.mark.asyncio
    async def test_create_task_with_output_pydantic_model_conversion(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with output_pydantic and model conversion"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "output_pydantic": "TestModel",
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_class,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_get_converter,
            patch(
                "src.services.execution.kernel.model_conversion_handler.configure_output_json_approach"
            ) as mock_configure_json,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup pydantic class
            mock_pydantic_class = MagicMock()
            mock_pydantic_class.__name__ = "TestModel"

            # Mock async function to return a coroutine
            async def mock_get_pydantic_class(name):
                return mock_pydantic_class

            mock_get_class.side_effect = mock_get_pydantic_class

            # Setup model conversion to use output_json approach
            mock_converter_cls = MagicMock()
            mock_get_converter.return_value = (
                mock_converter_cls,
                mock_pydantic_class,
                True,
                True,
            )

            mock_configured_args = {"test": "configured"}
            mock_configure_json.return_value = mock_configured_args

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance
            mock_configure_json.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_task_with_output_pydantic_custom_converter(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with output_pydantic and custom converter"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "output_pydantic": "TestModel",
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_class,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_get_converter,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup pydantic class
            mock_pydantic_class = MagicMock()
            mock_pydantic_class.__name__ = "TestModel"

            # Mock async function to return a coroutine
            async def mock_get_pydantic_class(name):
                return mock_pydantic_class

            mock_get_class.side_effect = mock_get_pydantic_class

            # Setup model conversion to use custom converter
            mock_converter_cls = MagicMock()
            mock_converter_cls.__name__ = "CustomConverter"
            mock_get_converter.return_value = (
                mock_converter_cls,
                mock_pydantic_class,
                False,
                True,
            )

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance
            call_args = mock_task_class.call_args
            assert call_args[1]["converter_cls"] == mock_converter_cls
            assert call_args[1]["output_pydantic"] == mock_pydantic_class

    @pytest.mark.asyncio
    async def test_create_task_with_output_pydantic_incompatible(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with output_pydantic but incompatible model"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "output_pydantic": "TestModel",
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_class,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_get_converter,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup pydantic class
            mock_pydantic_class = MagicMock()
            mock_pydantic_class.__name__ = "TestModel"

            # Mock async function to return a coroutine
            async def mock_get_pydantic_class(name):
                return mock_pydantic_class

            mock_get_class.side_effect = mock_get_pydantic_class

            # Setup model conversion to be incompatible
            mock_get_converter.return_value = (None, None, False, False)

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance
            call_args = mock_task_class.call_args
            assert call_args[1]["output_pydantic"] == mock_pydantic_class
