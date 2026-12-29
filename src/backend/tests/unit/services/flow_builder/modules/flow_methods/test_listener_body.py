"""Listener crew method body: memory, previous output, context injection and inert legacy fields."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_methods import FlowMethodFactory
from tests.unit.helpers.harness_double import patch_build

from .support import make_create_callbacks, make_flow_instance, make_task


class TestListenerMethodBody:

    @pytest.mark.asyncio
    async def test_listener_memory_all_disabled(self):
        """Covers lines 620-622: all listener agents have memory disabled."""
        task = make_task(has_kasal_memory_disabled=True)
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "job-1"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            MockTask.return_value = MagicMock(agent=task.agent, expected_output="out")
            mock_result = MagicMock()
            mock_result.raw = "listener result"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert crew_kwargs_captured.get("memory") is False

    @pytest.mark.asyncio
    async def test_listener_with_previous_output(self):
        """Covers lines 540-558: listener gets previous output, context injected."""
        task = make_task()
        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "job-2"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            runtime_task = MagicMock(agent=task.agent, expected_output="out")
            MockTask.return_value = runtime_task
            mock_result = MagicMock()
            mock_result.raw = "done"
            mock_wait.return_value = mock_result

            inner = method._meth
            # Pass previous output as results tuple
            result = await inner(mock_flow, "previous crew output")

        assert result == "done"

    @pytest.mark.asyncio
    async def test_listener_large_context_injection(self):
        """Covers lines 550-558: large previous output (>2K chars) - brief context."""
        task = make_task()
        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        mock_flow = make_flow_instance()
        large_output = "x" * 3000  # >2000 chars

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            MockTask.return_value = MagicMock(agent=task.agent, expected_output="out")
            mock_result = MagicMock()
            mock_result.raw = "done"
            mock_wait.return_value = mock_result

            inner = method._meth
            result = await inner(mock_flow, large_output)

        assert result == "done"

    @pytest.mark.asyncio
    async def test_listener_legacy_planning_crew_data_is_ignored(self):
        """Regression: the listener crew builder must also ignore a legacy
        planning=True / planning_llm crew row and resolve no planner LLM.

        Formerly ``test_listener_planning_with_llm``.
        """
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = True
        crew_data.planning_llm = "claude-3"
        crew_data.reasoning = False

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "job-p"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch("src.services.llm.manager.LLMManager") as MockLLM,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            mock_llm = MagicMock()
            MockLLM.get_llm = AsyncMock(return_value=mock_llm)
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            MockTask.return_value = MagicMock(agent=task.agent, expected_output="out")
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

            MockLLM.get_llm.assert_not_awaited()

        assert "planning" not in crew_kwargs_captured
        assert "planning_llm" not in crew_kwargs_captured
        assert "tasks" in crew_kwargs_captured

    @pytest.mark.asyncio
    async def test_listener_reasoning_not_set_on_crew_or_agents(self):
        """Regression: the listener crew builder must not turn crew_data.reasoning
        into a Crew kwarg, nor stamp it onto already-built agents.

        Formerly ``test_listener_reasoning``. The reasoning budget is applied to each
        agent's LLM at build time from the agent node's own fields.
        """
        task = make_task()
        task.agent.reasoning = False
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = None
        crew_data.verbose = None
        crew_data.reasoning = True

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            MockTask.return_value = MagicMock(agent=task.agent, expected_output="out")
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert "reasoning" not in crew_kwargs_captured
        assert task.agent.reasoning is False

    @pytest.mark.asyncio
    async def test_listener_json_tool_injection(self):
        """Covers lines 806-844: JSON previous output injected into tool _default_config."""
        task = make_task()

        # Tool with _default_config
        mock_tool = MagicMock()
        mock_tool._default_config = {"join_key_map": None, "config_json": ""}

        task.agent.tools = [mock_tool]

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        mock_flow = make_flow_instance()

        # Pipeline config JSON
        import json

        pipeline_config = json.dumps(
            {
                "join_key_map": {"key": "val"},
                "enrichment_joins": [],
                "filter_sets": [],
                "measure_resolutions": {},
            }
        )

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            MockTask.return_value = MagicMock(agent=task.agent, expected_output="out")
            mock_result = MagicMock()
            mock_result.raw = "done"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow, pipeline_config)

        # config_json should have been injected
        assert mock_tool._default_config.get("config_json") == pipeline_config

    @pytest.mark.asyncio
    async def test_listener_state_lookup_for_injection(self):
        """Covers lines 778-803: listener checks state for latest output."""
        task = make_task()
        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        # State has a listener output that is larger than results
        state = {"listener_0": "newer and longer output from flow state " * 10}
        mock_flow = make_flow_instance(state=state)

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as MockTask,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            MockTask.return_value = MagicMock(agent=task.agent, expected_output="out")
            mock_result = MagicMock()
            mock_result.raw = "done"
            mock_wait.return_value = mock_result

            inner = method._meth
            result = await inner(mock_flow, "short result")

        assert result == "done"
