"""Fixtures for the execution-workflow suites: a group context, crew and flow configs, and a service."""

import uuid
from unittest.mock import MagicMock, patch

import pytest

from src.schemas.execution import CrewConfig
from src.services.execution.kasal_service import KasalExecutionService
from src.services.execution.naming import ExecutionNameService
from src.services.execution.service import ExecutionService
from src.utils.user_context import GroupContext


@pytest.fixture
def mock_group_context():
    """Create mock group context."""
    context = MagicMock(spec=GroupContext)
    context.group_ids = ["group-1", "group-2"]
    context.user_id = "user-123"
    context.primary_group_id = "group-1"
    context.group_email = "test@example.com"
    context.access_token = None
    return context


@pytest.fixture
def sample_crew_config():
    """Sample crew configuration for testing."""
    return CrewConfig(
        agents_yaml={
            "researcher": {
                "role": "Senior Research Analyst",
                "goal": "Find and analyze relevant information",
                "backstory": "You are an expert research analyst",
                "tools": ["web_search"],
            }
        },
        tasks_yaml={
            "research_task": {
                "description": "Research the latest trends in AI",
                "agent": "researcher",
                "expected_output": "A comprehensive report",
            }
        },
        model="gpt-4o-mini",
        execution_type="crew",
        inputs={"topic": "artificial intelligence"},
        schema_detection_enabled=True,
    )


@pytest.fixture
def sample_flow_config():
    """Sample flow configuration for testing."""
    flow_id = uuid.uuid4()
    return CrewConfig(
        agents_yaml={},
        tasks_yaml={},
        model="gpt-4o-mini",
        execution_type="flow",
        inputs={"flow_id": str(flow_id)},
        schema_detection_enabled=False,
        flow_id=flow_id,
        nodes=[
            {"id": "start", "type": "agent", "data": {"name": "Start Agent"}},
            {"id": "task1", "type": "task", "data": {"name": "Process Data"}},
        ],
        edges=[{"source": "start", "target": "task1", "data": {}}],
    )


@pytest.fixture
def execution_service():
    """Create ExecutionService instance for testing."""
    with (
        patch(
            "src.services.execution.service.ExecutionNameService.create"
        ) as mock_name_service,
        patch(
            "src.services.execution.service.KasalExecutionService"
        ) as mock_crew_service,
    ):

        mock_name_service.return_value = MagicMock(spec=ExecutionNameService)
        mock_crew_service.return_value = MagicMock(spec=KasalExecutionService)

        service = ExecutionService()
        return service
