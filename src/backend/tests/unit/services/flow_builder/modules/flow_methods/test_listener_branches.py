"""Listener method branches: the no-results path and state injection."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build


class TestListenerMethodBranches:
    """Test branches inside the listener method execution."""

    def _make_task(self):
        agent = MagicMock()
        agent.role = "Listener Agent"
        agent.tools = []
        agent._kasal_memory_disabled = False
        task = MagicMock()
        task.description = "Listener task"
        task.expected_output = "Output"
        task.agent = agent
        return task

    @pytest.mark.asyncio
    async def test_listener_with_no_results(self):
        """Listener called with no results (no previous output)."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[self._make_task()],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_name="Listener Crew",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.return_value = MagicMock(raw="listener result")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            result = await inner(mock_flow)  # No results arg

        assert result is not None

    @pytest.mark.asyncio
    async def test_listener_with_large_previous_output(self):
        """Large previous output (>2000 chars) takes the truncated path."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[self._make_task()],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_name="Listener Crew",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        large_output = "A" * 5000  # > 2000 chars

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.return_value = MagicMock(raw="listener result from large input")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            result = await inner(mock_flow, large_output)

        assert result is not None

    @pytest.mark.asyncio
    async def test_listener_with_json_previous_output(self):
        """JSON previous output triggers tool _default_config injection."""
        import json

        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        agent = MagicMock()
        agent.role = "Listener Agent"
        agent.tools = []
        agent._kasal_memory_disabled = False

        mock_tool = MagicMock()
        mock_tool._default_config = {"config_json": ""}
        agent.tools = [mock_tool]

        task = MagicMock()
        task.description = "Process output"
        task.expected_output = "Processed"
        task.agent = agent

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_name="Listener Crew",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        pipeline_output = json.dumps(
            {
                "join_key_map": {"key": "val"},
                "enrichment_joins": [],
                "filter_sets": {},
            }
        )

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.return_value = MagicMock(raw="processed result")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            result = await inner(mock_flow, pipeline_output)

        assert result is not None

    @pytest.mark.asyncio
    async def test_listener_injects_into_crewai_adapted_tool(self):
        """The CrewAI harness wraps every tool in a KasalToolAdapter that has
        no `_default_config` of its own — only a `.kasal_tool` property
        pointing at the real Kasal tool. Without unwrapping, the injection
        loop's `hasattr(tool, "_default_config")` is always False for these,
        so a chained flow (Pipeline Config Generator -> UC Metric View
        Generator) silently injects nothing and UCMV falls back to its own
        weaker direct-API extraction. Regression for that unwrap."""
        import json

        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        class _RealKasalTool:
            """No MagicMock: a real object so hasattr() behaves like prod."""

            def __init__(self):
                self._default_config = {"config_json": ""}

        class _CrewAIAdapter:
            """Mirrors harnesses/crewai/tools.py's KasalToolAdapter shape:
            name/description carried, no _default_config of its own."""

            def __init__(self, inner):
                self.name = type(inner).__name__
                self.kasal_tool = inner

        real_tool = _RealKasalTool()
        adapted_tool = _CrewAIAdapter(real_tool)

        agent = MagicMock()
        agent.role = "Listener Agent"
        agent.tools = [adapted_tool]
        agent._kasal_memory_disabled = False

        task = MagicMock()
        task.description = "Process output"
        task.expected_output = "Processed"
        task.agent = agent

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_name="Listener Crew",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        pipeline_output = json.dumps(
            {
                "join_key_map": {"key": "val"},
                "enrichment_joins": [],
                "filter_sets": {},
            }
        )

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.return_value = MagicMock(raw="processed result")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            await inner(mock_flow, pipeline_output)

        assert real_tool._default_config["config_json"] != ""
        assert json.loads(real_tool._default_config["config_json"]) == {
            "join_key_map": {"key": "val"},
            "enrichment_joins": [],
            "filter_sets": {},
        }

    @pytest.mark.asyncio
    async def test_listener_with_memory_disabled_agent(self):
        """All agents memory disabled -> crew_memory=False for listener."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        agent = MagicMock()
        agent.role = "No Mem Agent"
        agent.tools = []
        agent._kasal_memory_disabled = True

        task = MagicMock()
        task.description = "Task"
        task.expected_output = "Output"
        task.agent = agent

        crew_data = MagicMock()
        crew_data.memory = None
        crew_data.process = "sequential"
        crew_data.verbose = True
        crew_data.planning = False
        crew_data.reasoning = False

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[task],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_name="Listener Crew",
            crew_data=crew_data,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.return_value = MagicMock(raw="result")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            await inner(mock_flow, "prev output")

            call_kwargs = mock_crew_cls.call_args[1]
            assert call_kwargs.get("memory") is False

    @pytest.mark.asyncio
    async def test_listener_timeout(self):
        """Listener method handles asyncio.TimeoutError correctly."""

        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=[
                MagicMock(
                    description="t",
                    expected_output="o",
                    agent=MagicMock(role="r", tools=[]),
                )
            ],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.side_effect = asyncio.TimeoutError()

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            with pytest.raises(TimeoutError):
                await inner(mock_flow, "prev output")

    @pytest.mark.asyncio
    async def test_listener_stores_result_in_state(self):
        """Result from listener execution is stored in flow state."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_1",
            listener_tasks=[
                MagicMock(
                    description="t",
                    expected_output="o",
                    agent=MagicMock(role="r", tools=[]),
                )
            ],
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_name="Stored Result Crew",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "task"
            ) as mock_task_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew_cls.return_value = MagicMock()
            mock_task_cls.return_value = MagicMock()
            mock_wait.return_value = MagicMock(raw="stored_result")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            await inner(mock_flow, "prev output")

        assert mock_flow.state.get("listener_1") == "stored_result"
