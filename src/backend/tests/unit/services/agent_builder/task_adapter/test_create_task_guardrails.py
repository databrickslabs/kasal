"""create_task wiring the configured guardrail and surviving its failures."""

from unittest.mock import AsyncMock, MagicMock, mock_open, patch

import pytest

from src.services.agent_builder.task_adapter import create_task
from tests.unit.helpers.harness_double import patch_build

from .create_task_support import CreateTaskCase


class TestCreateTaskGuardrails(CreateTaskCase):
    """create_task wires the configured guardrail and survives its failures."""

    @pytest.mark.asyncio
    async def test_create_task_with_guardrail_validation_success(
        self, mock_agent, mock_tools_list
    ):
        """Test guardrail validation function with successful validation"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "guardrail": {"type": "test"},
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch("src.core.logger.LoggerManager") as mock_logger_manager,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup logger manager
            mock_logger_instance = MagicMock()
            mock_logger_instance._log_dir = "/tmp/logs"
            mock_logger_manager.get_instance.return_value = mock_logger_instance

            # Setup guardrail that validates successfully
            mock_guardrail = MagicMock()
            mock_guardrail.validate.return_value = {
                "valid": True,
                "feedback": "Good output",
            }
            mock_factory.create_guardrail.return_value = mock_guardrail

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            with patch("builtins.open", mock_open()):
                result = await create_task(
                    task_key="test_task",
                    task_config=task_config,
                    agent=mock_agent,
                    tools=mock_tools_list,
                )

            assert result == mock_task_instance

            # Test the guardrail validation function
            call_args = mock_task_class.call_args
            guardrail_func = call_args[1]["guardrail"]

            # Test successful validation
            validation_result = guardrail_func("test output")
            assert validation_result == (True, "test output")

    @pytest.mark.asyncio
    async def test_create_task_with_guardrail_validation_failure(
        self, mock_agent, mock_tools_list
    ):
        """Test guardrail validation function with failed validation"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "guardrail": {"type": "test"},
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch("src.core.logger.LoggerManager") as mock_logger_manager,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup logger manager
            mock_logger_instance = MagicMock()
            mock_logger_instance._log_dir = "/tmp/logs"
            mock_logger_manager.get_instance.return_value = mock_logger_instance

            # Setup guardrail that validates unsuccessfully
            mock_guardrail = MagicMock()
            mock_guardrail.validate.return_value = {
                "valid": False,
                "feedback": "Output failed validation",
            }
            mock_factory.create_guardrail.return_value = mock_guardrail

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            with patch("builtins.open", mock_open()):
                result = await create_task(
                    task_key="test_task",
                    task_config=task_config,
                    agent=mock_agent,
                    tools=mock_tools_list,
                )

            assert result == mock_task_instance

            # Test the guardrail validation function
            call_args = mock_task_class.call_args
            guardrail_func = call_args[1]["guardrail"]

            # Test failed validation
            validation_result = guardrail_func("bad output")
            assert validation_result == (False, "Output failed validation")

    @pytest.mark.asyncio
    async def test_create_task_with_guardrail_validation_exception(
        self, mock_agent, mock_tools_list
    ):
        """Test guardrail validation function with exception during validation"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "guardrail": {"type": "test"},
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch("src.core.logger.LoggerManager") as mock_logger_manager,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup logger manager
            mock_logger_instance = MagicMock()
            mock_logger_instance._log_dir = "/tmp/logs"
            mock_logger_manager.get_instance.return_value = mock_logger_instance

            # Setup guardrail that raises exception
            mock_guardrail = MagicMock()
            mock_guardrail.validate.side_effect = Exception("Validation error")
            mock_factory.create_guardrail.return_value = mock_guardrail

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            with patch("builtins.open", mock_open()):
                result = await create_task(
                    task_key="test_task",
                    task_config=task_config,
                    agent=mock_agent,
                    tools=mock_tools_list,
                )

            assert result == mock_task_instance

            # Test the guardrail validation function
            call_args = mock_task_class.call_args
            guardrail_func = call_args[1]["guardrail"]

            # Test exception during validation
            validation_result = guardrail_func("test output")
            assert validation_result[0] is False
            assert "Validation error: Validation error" in validation_result[1]
