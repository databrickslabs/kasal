"""Starting-point crew method branches (memory, legacy crew rows) and method naming."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build


class TestStartingPointMethodBranches:
    """Test branches inside the starting_point crew execution."""

    def _make_task(self, agent=None):
        task = MagicMock()
        task.description = "Test task description"
        task.expected_output = "Expected output"
        task.context = None
        if agent is None:
            agent = MagicMock()
            agent.role = "Test Agent"
            agent.tools = []
            agent._kasal_memory_disabled = False
        task.agent = agent
        return task

    def _make_crew_data(
        self,
        memory=None,
        process="sequential",
        verbose=True,
        planning=False,
        reasoning=False,
    ):
        crew_data = MagicMock()
        crew_data.memory = memory
        crew_data.process = process
        crew_data.verbose = verbose
        crew_data.planning = planning
        crew_data.reasoning = reasoning
        return crew_data

    def test_method_created_with_hierarchical_process(self):
        """create_starting_point_crew_method with hierarchical process."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        crew_data = self._make_crew_data(process="hierarchical")
        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[self._make_task()],
            crew_name="Hierarchical Crew",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_data=crew_data,
        )
        assert callable(method)

    def test_method_created_with_all_agents_memory_disabled(self):
        """When all agents have _kasal_memory_disabled=True, crew_memory=False."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        agent = MagicMock()
        agent.role = "Disabled Memory Agent"
        agent.tools = []
        agent._kasal_memory_disabled = True
        task = self._make_task(agent=agent)

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="No Memory Crew",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_data=None,
        )
        assert callable(method)

    def test_method_created_with_legacy_planning_crew_data(self):
        """A legacy crew row still carrying planning=True/planning_llm builds fine.

        Formerly ``test_method_with_planning_enabled``. The planner was removed, so
        these fields are inert -- but old saved crews must not break the factory.
        """
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        crew_data = self._make_crew_data(planning=True)
        crew_data.planning_llm = None

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[self._make_task()],
            crew_name="Legacy Planning Crew",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_data=crew_data,
        )
        assert callable(method)

    def test_method_with_reasoning_enabled(self):
        """create_starting_point_crew_method with reasoning=True."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        crew_data = self._make_crew_data(reasoning=True)
        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[self._make_task()],
            crew_name="Reasoning Crew",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_data=crew_data,
        )
        assert callable(method)

    @pytest.mark.asyncio
    async def test_starting_method_with_crew_memory_false(self):
        """crew_data.memory=False -> crew_memory is False."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        crew_data = self._make_crew_data(memory=False)
        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[self._make_task()],
            crew_name="No Memory Crew",
            callbacks={"job_id": "j1"},
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
            crew_data=crew_data,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        with patch_build(
            "src.services.flow_builder.modules.flow_methods", "crew"
        ) as mock_crew_cls:
            mock_crew = MagicMock()
            mock_crew.kickoff_async = AsyncMock(return_value=MagicMock(raw="result"))
            mock_crew_cls.return_value = mock_crew

            with patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait:
                mock_wait.return_value = MagicMock(raw="result")
                inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
                await inner(mock_flow)

            # Crew was created
            mock_crew_cls.assert_called_once()
            call_kwargs = mock_crew_cls.call_args[1]
            assert call_kwargs.get("memory") is False

    @pytest.mark.asyncio
    async def test_starting_method_no_callbacks_job_id(self):
        """No job_id in callbacks -> skips callback setup."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        mock_create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[self._make_task()],
            crew_name="No Callback Crew",
            callbacks={},  # No job_id
            group_context=None,
            create_execution_callbacks=mock_create_callbacks,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as mock_crew_cls,
            patch("asyncio.wait_for", new_callable=AsyncMock) as mock_wait,
        ):
            mock_crew = MagicMock()
            mock_crew_cls.return_value = mock_crew
            mock_wait.return_value = MagicMock(raw="done")

            inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
            await inner(mock_flow)

            # Callbacks should not be set (no job_id)
            mock_create_callbacks.assert_not_called()


class TestMethodNaming:
    """Ensure method __name__ is always set correctly."""

    def test_starting_point_method_name(self):
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="my_custom_start",
            task_list=[MagicMock(description="t", agent=MagicMock(role="r", tools=[]))],
            crew_name="Test",
            callbacks=None,
            group_context=None,
            create_execution_callbacks=MagicMock(
                return_value=(MagicMock(), MagicMock())
            ),
        )
        assert method.__name__ == "my_custom_start"

    def test_listener_method_name(self):
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_listener_method(
            method_name="my_listener",
            listener_tasks=[
                MagicMock(description="t", agent=MagicMock(role="r", tools=[]))
            ],
            method_condition="some_start",
            condition_type="NONE",
            callbacks=None,
            group_context=None,
            create_execution_callbacks=MagicMock(
                return_value=(MagicMock(), MagicMock())
            ),
        )
        assert method.__name__ == "my_listener"

    def test_skipped_starting_method_name(self):
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="skipped_start",
            crew_name="Crew",
            crew_sequence=1,
            is_starting_point=True,
        )
        assert method.__name__ == "skipped_start"

    def test_skipped_listener_method_name(self):
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="skipped_listener",
            crew_name="Crew",
            crew_sequence=2,
            is_starting_point=False,
            method_condition="start",
        )
        assert method.__name__ == "skipped_listener"
