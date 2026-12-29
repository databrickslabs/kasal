"""Task builders for the TaskConfig.configure_task tests."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock


def make_task_data(**kwargs):
    defaults = dict(
        name="Test Task",
        description="Do something",
        expected_output="Something done",
        agent_id=None,
        tools=[],
        tool_configs={},
        async_execution=False,
        human_input=False,
        guardrail=None,
        config={},
        markdown=False,
    )
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


def make_real_task_with_mock_agent():
    """Create a mock task and agent that work for TaskConfig tests.

    We can't create real CrewAI Task/Agent objects without API keys,
    so we use mocks with the right attributes and class hierarchy.
    """
    from src.services.execution.runtime import BaseAgent

    agent = MagicMock(spec=BaseAgent)
    agent.role = "Tester"
    agent.goal = "Test"
    agent.backstory = "A test agent"
    agent.tools = []
    agent.llm = MagicMock()
    agent.memory = False
    # Make it pass isinstance checks
    agent.__class__ = BaseAgent

    task = MagicMock()
    task.description = "Test task description"
    task.expected_output = "Expected output"
    task.agent = agent
    task.guardrail = None
    task.retry_on_fail = False
    task.callback = None
    task.async_execution = False
    task.human_input = False

    return task, agent


def make_mock_session_ctx():
    """Helper to create a mock session context manager."""

    mock_session = AsyncMock()
    mock_session_ctx = MagicMock()
    mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session_ctx.__aexit__ = AsyncMock(return_value=False)
    return mock_session_ctx, mock_session
