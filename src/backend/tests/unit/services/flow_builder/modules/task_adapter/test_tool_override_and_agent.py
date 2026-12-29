"""The tool-override helper and TaskConfig agent resolution for a task."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.task_adapter import (
    TaskConfig,
    _resolve_tool_override,
)

from .support import make_task_data

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestResolveToolOverride:

    def test_no_tool_configs_returns_none(self):
        tf = MagicMock()
        assert _resolve_tool_override(tf, "1", None) is None
        assert _resolve_tool_override(tf, "1", {}) is None

    def test_direct_lookup_by_tool_id(self):
        tf = MagicMock()
        configs = {"1": {"key": "value"}}
        result = _resolve_tool_override(tf, "1", configs)
        assert result == {"key": "value"}

    def test_lookup_by_tool_title(self):
        tf = MagicMock()
        tool_info = MagicMock()
        tool_info.title = "MyTool"
        tf.get_tool_info.return_value = tool_info
        configs = {"MyTool": {"override": True}}
        result = _resolve_tool_override(tf, "42", configs)
        assert result == {"override": True}

    def test_lookup_by_title_not_found_in_configs(self):
        tf = MagicMock()
        tool_info = MagicMock()
        tool_info.title = "UnknownTool"
        tf.get_tool_info.return_value = tool_info
        configs = {"OtherTool": {"x": 1}}
        result = _resolve_tool_override(tf, "42", configs)
        assert result is None

    def test_tool_info_none(self):
        tf = MagicMock()
        tf.get_tool_info.return_value = None
        result = _resolve_tool_override(tf, "99", {"SomeTool": {}})
        assert result is None

    def test_tool_info_no_title(self):
        tf = MagicMock()
        tool_info = MagicMock(spec=[])  # no 'title' attribute
        tf.get_tool_info.return_value = tool_info
        result = _resolve_tool_override(tf, "99", {"SomeTool": {}})
        assert result is None


class TestResolveAgentForTask:

    @pytest.mark.asyncio
    async def test_no_agent_id_and_no_flow_data(self):
        task_data = make_task_data(agent_id=None)
        result = await TaskConfig._resolve_agent_for_task(task_data, None, None)
        assert result is None

    @pytest.mark.asyncio
    async def test_agent_found_via_repo(self):
        agent_id = uuid.uuid4()
        task_data = make_task_data(agent_id=agent_id)
        agent_data = MagicMock()
        agent_data.id = agent_id

        mock_agent = MagicMock()
        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=agent_data)

        with patch(
            "src.services.flow_builder.modules.agent_adapter.AgentConfig.configure_agent_and_tools",
            new=AsyncMock(return_value=mock_agent),
        ):
            result = await TaskConfig._resolve_agent_for_task(
                task_data, None, {"agent": agent_repo}
            )

        assert result is mock_agent

    @pytest.mark.asyncio
    async def test_a_miss_in_the_runs_bundle_is_not_retried_on_the_table(self):
        # The bundle's read is scoped to the run's workspace; a direct table
        # read after a miss would return another workspace's agent.
        agent_id = uuid.uuid4()
        task_data = make_task_data(agent_id=agent_id)
        mock_agent = MagicMock()

        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=None)

        fallback_repo = MagicMock()
        fallback_repo.get = AsyncMock(return_value=MagicMock())

        with (
            patch(
                "src.repositories.agent_repository.AgentRepository",
                return_value=fallback_repo,
            ),
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig.configure_agent_and_tools",
                new=AsyncMock(return_value=mock_agent),
            ),
        ):
            result = await TaskConfig._resolve_agent_for_task(
                task_data, None, {"agent": agent_repo}
            )

        assert result is None
        agent_repo.get.assert_awaited_once_with(agent_id)
        fallback_repo.get.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_agent_configure_fails_returns_none(self):
        agent_id = uuid.uuid4()
        task_data = make_task_data(agent_id=agent_id)
        agent_data = MagicMock()

        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=agent_data)

        with patch(
            "src.services.flow_builder.modules.agent_adapter.AgentConfig.configure_agent_and_tools",
            new=AsyncMock(return_value=None),
        ):
            result = await TaskConfig._resolve_agent_for_task(
                task_data, None, {"agent": agent_repo}
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_agent_id_not_found_in_db_returns_none(self):
        agent_id = uuid.uuid4()
        task_data = make_task_data(agent_id=agent_id)

        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=None)

        result = await TaskConfig._resolve_agent_for_task(
            task_data, None, {"agent": agent_repo}
        )

        assert result is None
        agent_repo.get.assert_awaited_once_with(agent_id)
