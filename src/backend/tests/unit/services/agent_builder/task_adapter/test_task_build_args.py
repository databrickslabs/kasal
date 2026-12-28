"""create_task: the arguments handed to the built task, its id, and its tools."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task

from .support import base_task_config, create_task_patched, make_agent, task_deps


class TestCreateTaskBasic:
    @pytest.mark.asyncio
    async def test_basic_task_creation(self):
        agent = make_agent()
        task, mock_cls = await create_task_patched(
            "task1",
            base_task_config(),
            agent,
        )
        assert task is not None
        mock_cls.assert_called_once()

    @pytest.mark.asyncio
    async def test_markdown_appends_to_description(self):
        agent = make_agent()
        task, mock_cls = await create_task_patched(
            "task-md",
            base_task_config(markdown=True),
            agent,
        )
        call_kwargs = mock_cls.call_args[1]
        assert "markdown" in call_kwargs.get("description", "").lower()

    @pytest.mark.asyncio
    async def test_task_id_stored_without_prefix(self):
        agent = make_agent()
        task, mock_cls = await create_task_patched(
            "task-prefix",
            base_task_config(id="task-abc12345"),
            agent,
        )
        assert task._kasal_task_id == "abc12345"

    @pytest.mark.asyncio
    async def test_async_execution_field_defaults_false(self):
        agent = make_agent()
        task, mock_cls = await create_task_patched(
            "task-async",
            base_task_config(),
            agent,
        )
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("async_execution", False) is False

    @pytest.mark.asyncio
    async def test_output_json_string_value_skipped(self):
        """String output_json values should be skipped."""
        agent = make_agent()
        task, mock_cls = await create_task_patched(
            "task-json-str",
            base_task_config(output_json="SomeClass"),
            agent,
        )
        call_kwargs = mock_cls.call_args[1]
        assert "output_json" not in call_kwargs

    @pytest.mark.asyncio
    async def test_human_input_included(self):
        agent = make_agent()
        task, mock_cls = await create_task_patched(
            "task-human",
            base_task_config(human_input=True),
            agent,
        )
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("human_input") is True

    @pytest.mark.asyncio
    async def test_task_creation_exception_reraises(self):
        agent = make_agent()
        with (task_deps(agent) as deps,):

            deps.task_cls.side_effect = Exception("task creation failed")

            with pytest.raises(Exception, match="task creation failed"):
                await create_task(
                    task_key="failing-task",
                    task_config=base_task_config(),
                    agent=agent,
                )


class TestCreateTaskToolResolution:
    @pytest.mark.asyncio
    async def test_tool_service_resolves_tool_ids(self):
        agent = make_agent()
        task_config = base_task_config(tools=["tool-uuid-1"])
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mock_tool_instance = MagicMock(name="SearchTool")
        mock_tool_factory.create_tool = MagicMock(return_value=mock_tool_instance)

        with (
            task_deps(agent),
            patch(
                "src.services.agent_builder.task_adapter.resolve_tool_ids_to_names",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_resolve.return_value = ["SearchTool"]

            await create_task(
                task_key="tool-task",
                task_config=task_config,
                agent=agent,
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        mock_resolve.assert_called_once()
        mock_tool_factory.create_tool.assert_called()

    @pytest.mark.asyncio
    async def test_mcp_tuple_tool_expanded_in_task(self):
        agent = make_agent()
        task_config = base_task_config(tools=["mcp-tool"])
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mcp_t1 = MagicMock()
        mcp_t2 = MagicMock()
        mock_tool_factory.create_tool = MagicMock(return_value=(True, [mcp_t1, mcp_t2]))

        with (
            task_deps(agent) as deps,
            patch(
                "src.services.agent_builder.task_adapter.resolve_tool_ids_to_names",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_resolve.return_value = ["MCPTool"]

            await create_task(
                task_key="mcp-tuple-task",
                task_config=task_config,
                agent=agent,
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        call_kwargs = deps.task_cls.call_args[1]
        assert mcp_t1 in call_kwargs.get("tools", [])
        assert mcp_t2 in call_kwargs.get("tools", [])

    @pytest.mark.asyncio
    async def test_auto_resolve_tools_from_tool_configs(self):
        """When tools array is empty but tool_configs has keys, auto-resolve."""
        agent = make_agent()
        task_config = base_task_config(
            tools=[],
            tool_configs={"GenieTool": {"spaceId": "space-1"}},
        )
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mock_genie = MagicMock(name="GenieTool")
        mock_tool_factory.create_tool = MagicMock(return_value=mock_genie)

        with (task_deps(agent),):

            await create_task(
                task_key="auto-resolve-task",
                task_config=task_config,
                agent=agent,
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        mock_tool_factory.create_tool.assert_called_with(
            "GenieTool",
            result_as_answer=False,
            tool_config_override={"spaceId": "space-1"},
        )

    @pytest.mark.asyncio
    async def test_debug_logging_for_special_tools(self):
        """SerperDevTool triggers extra debug logging in create_task."""
        agent = make_agent()
        task_config = base_task_config(
            tools=["serper-id"],
            tool_configs={"SerperDevTool": {"api_key": "sk-test"}},
        )
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mock_serper = MagicMock(name="SerperDevTool")
        mock_tool_factory.create_tool = MagicMock(return_value=mock_serper)

        with (
            task_deps(agent),
            patch(
                "src.services.agent_builder.task_adapter.resolve_tool_ids_to_names",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_resolve.return_value = ["SerperDevTool"]

            task = await create_task(
                task_key="serper-task",
                task_config=task_config,
                agent=agent,
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )
        assert task is not None
