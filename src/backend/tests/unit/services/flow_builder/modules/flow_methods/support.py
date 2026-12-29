"""Task, flow and callback doubles for the flow method body tests."""

from unittest.mock import MagicMock


def make_task(role="Agent", has_context=False, has_kasal_memory_disabled=False):
    """Create a minimal mock task."""
    agent = MagicMock()
    agent.role = role
    agent.tools = []
    agent.llm = MagicMock()
    agent.llm.model = "gpt-4o"
    agent.llm.max_tokens = None
    agent.llm.timeout = None
    agent._kasal_memory_disabled = has_kasal_memory_disabled
    agent.reasoning = False

    task = MagicMock()
    task.agent = agent
    task.description = "Test task " * 5  # >50 chars to test truncation
    task.expected_output = "Output"
    if has_context:
        task.context = [MagicMock()]  # Non-empty context list
    else:
        task.context = []
    return task


def make_flow_instance(state=None):
    """Create a mock flow instance."""
    mock_flow = MagicMock()
    mock_flow.state = state if state is not None else {}
    return mock_flow


def make_create_callbacks():
    return MagicMock(return_value=(MagicMock(), MagicMock()))
