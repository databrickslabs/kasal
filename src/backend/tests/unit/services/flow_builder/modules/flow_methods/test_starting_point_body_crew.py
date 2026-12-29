"""Starting-point crew method body: crew options, inert legacy fields and result handling."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_methods import FlowMethodFactory
from tests.unit.helpers.harness_double import patch_build

from .support import make_create_callbacks, make_flow_instance, make_task


class TestStartingPointBodyCrewOptions:
    """Starting-point crew body: task context, hierarchical process, and inert legacy planning and reasoning."""

    @pytest.mark.asyncio
    async def test_task_with_context_logs_dependency(self):
        """Covers line 222: task with context list logs dependency count."""
        task = make_task(has_context=True)
        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={"job_id": "job-1"},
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
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            mock_result = MagicMock()
            mock_result.raw = "done"
            mock_wait.return_value = mock_result

            inner = method._meth
            result = await inner(mock_flow)

        assert result == "done"

    @pytest.mark.asyncio
    async def test_crew_hierarchical_process(self):
        """Covers lines 282-283: hierarchical process type."""
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = "hierarchical"
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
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
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert "process" in crew_kwargs_captured

    @pytest.mark.asyncio
    async def test_legacy_planning_crew_data_is_ignored(self):
        """Regression: a legacy crew row with planning=True + planning_llm set must
        NOT produce a planner on the flow crew, and must NOT resolve a planner LLM.

        Formerly ``test_planning_with_planning_llm``. The CrewAI-style prose planner
        was removed (the vendored engine has no planner), so resolving a
        ``planning_llm`` here was a wasted model lookup on every flow crew build.
        """
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = True
        crew_data.planning_llm = "claude-3"
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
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
            patch("src.services.llm.manager.LLMManager") as MockLLM,
        ):
            mock_llm = MagicMock()
            MockLLM.get_llm = AsyncMock(return_value=mock_llm)
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

            # No planner LLM was resolved for the removed planner.
            MockLLM.get_llm.assert_not_awaited()

        assert "planning" not in crew_kwargs_captured
        assert "planning_llm" not in crew_kwargs_captured
        # The crew is still built normally.
        assert "tasks" in crew_kwargs_captured

    @pytest.mark.asyncio
    async def test_legacy_planning_does_not_borrow_agent_llm(self):
        """Regression: planning=True with no planning_llm must not fall back to
        borrowing the first agent's LLM as a planner LLM.

        Formerly ``test_planning_fallback_to_agent_llm``.
        """
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = True
        crew_data.planning_llm = None  # No planning LLM
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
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
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert "planning" not in crew_kwargs_captured
        assert "planning_llm" not in crew_kwargs_captured

    @pytest.mark.asyncio
    async def test_reasoning_not_set_on_crew_or_agents(self):
        """Regression: reasoning is the MODEL's native reasoning budget, applied to
        each agent's LLM at build time (kernel/agent_builder._apply_reasoning_effort)
        from the agent node's own reasoning/reasoning_config fields.

        Formerly ``test_reasoning_propagated_to_agents``. crew_data.reasoning must no
        longer become a Crew kwarg, and must no longer be stamped onto already-built
        agents after the fact.
        """
        task = make_task()
        task.agent.reasoning = False
        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = None
        crew_data.verbose = None
        crew_data.reasoning = True

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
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
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert "reasoning" not in crew_kwargs_captured
        # The already-built agent is left untouched.
        assert task.agent.reasoning is False


class TestStartingPointBodyResults:
    """Starting-point crew body: result fallbacks, state storage and the long-raw diagnostic."""

    @pytest.mark.asyncio
    async def test_result_none_fallback(self):
        """Covers line 443: result is None → serializable_result = None."""
        task = make_task()
        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={},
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
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            mock_wait.return_value = None  # Returns None

            inner = method._meth
            result = await inner(mock_flow)

        assert result is None

    @pytest.mark.asyncio
    async def test_result_not_raw_string_fallback(self):
        """Covers line 441-442: result has no raw but is not None → str(result)."""
        task = make_task()
        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        mock_flow = make_flow_instance()

        class NoRaw:
            def __str__(self):
                return "no raw result"

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            no_raw = NoRaw()
            mock_wait.return_value = no_raw

            inner = method._meth
            result = await inner(mock_flow)

        assert result == "no raw result"

    @pytest.mark.asyncio
    async def test_state_stored_in_dict(self):
        """Covers lines 450-453: result stored in state dict."""
        task = make_task()
        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="My Crew",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        mock_flow = make_flow_instance(state={})

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            mock_result = MagicMock()
            mock_result.raw = "stored result"
            mock_wait.return_value = mock_result

            inner = method._meth
            result = await inner(mock_flow)

        assert result == "stored result"
        assert mock_flow.state.get("starting_point_0") == "stored result"

    @pytest.mark.asyncio
    async def test_result_long_raw_diagnostic(self):
        """Covers lines 427-431: result.raw length >400 - logs first/last 200 chars."""
        task = make_task()
        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
        )

        mock_flow = make_flow_instance()
        long_result = "x" * 500  # >400 chars

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            mock_result = MagicMock()
            mock_result.raw = long_result
            mock_wait.return_value = mock_result

            inner = method._meth
            result = await inner(mock_flow)

        assert result == long_result
