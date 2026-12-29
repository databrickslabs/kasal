"""FlowRunnerService construction, module constants and async method signatures."""

import inspect
from unittest.mock import MagicMock, Mock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.services.flow_builder.flow_runner_service import FlowRunnerService


class TestFlowRunnerServiceInit:
    """Tests for FlowRunnerService initialization."""

    def test_init_with_session(self):
        """Test initialization with database session."""
        mock_session = MagicMock(spec=AsyncSession)

        with patch(
            "src.services.flow_builder.flow_runner_service.FlowExecutionService"
        ):
            with patch("src.services.flow_builder.flow_runner_service.FlowRepository"):
                service = FlowRunnerService(mock_session)

        assert service.db == mock_session

    def test_flow_runner_service_init_creates_only_what_it_uses(self):
        """__init__ builds the flow repository and the execution service — no more.

        It used to construct TaskRepository/AgentRepository/ToolRepository/
        CrewRepository too, and NONE of them was ever read: the dynamic-flow path
        builds its own bundle for BackendFlow. Four dead attributes, four
        cross-domain repository constructions that meant nothing.
        """
        mock_db = Mock()

        with (
            patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_flow_exec_service,
            patch(
                "src.services.flow_builder.flow_runner_service.FlowRepository"
            ) as mock_flow_repo,
        ):
            FlowRunnerService(mock_db)

            mock_flow_exec_service.assert_called_once_with(mock_db)
            mock_flow_repo.assert_called_once_with(mock_db)

    def test_flow_runner_service_init_stores_attributes(self):
        """Test FlowRunnerService __init__ stores all attributes correctly"""
        mock_db = Mock()

        with (
            patch("src.services.flow_builder.flow_runner_service.FlowExecutionService"),
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
        ):
            service = FlowRunnerService(mock_db)

            assert hasattr(service, "db")
            assert hasattr(service, "flow_execution_service")
            assert hasattr(service, "flow_repo")
            # The task/agent/tool/crew repositories are deliberately absent.
            for gone in ("task_repo", "agent_repo", "tool_repo", "crew_repo"):
                assert not hasattr(service, gone), f"{gone} came back"

            assert service.db == mock_db


class TestFlowRunnerServiceConstants:
    """Test FlowRunnerService constants and module-level attributes"""

    def test_logger_initialization(self):
        """Test logger is properly initialized"""
        from src.services.flow_builder.flow_runner_service import logger

        assert logger is not None
        assert hasattr(logger, "info")
        assert hasattr(logger, "error")
        assert hasattr(logger, "warning")

    def test_required_imports(self):
        """Test that required imports are available"""
        from src.services.flow_builder import flow_runner_service

        # Check module has the expected structure
        assert hasattr(flow_runner_service, "FlowRunnerService")
        assert hasattr(flow_runner_service, "logger")


class TestFlowRunnerServiceMethodSignatures:
    """Test FlowRunnerService method signatures and basic structure"""

    @pytest.fixture
    def service(self):
        """Create a service with mocked dependencies"""
        mock_db = Mock()
        with patch(
            "src.services.flow_builder.flow_runner_service.FlowExecutionService"
        ):
            with patch("src.services.flow_builder.flow_runner_service.FlowRepository"):
                return FlowRunnerService(mock_db)

    def test_run_flow_is_async(self, service):
        """Test run_flow method is async"""
        assert hasattr(service, "run_flow")
        assert callable(service.run_flow)
        assert inspect.iscoroutinefunction(service.run_flow)

    def test_get_flow_execution_is_async(self, service):
        """Test get_flow_execution method is async"""
        assert hasattr(service, "get_flow_execution")
        assert callable(service.get_flow_execution)
        assert inspect.iscoroutinefunction(service.get_flow_execution)
