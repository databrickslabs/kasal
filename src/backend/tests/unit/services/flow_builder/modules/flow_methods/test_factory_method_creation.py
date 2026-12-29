"""FlowMethodFactory: creating starting-point, listener and skipped-crew methods."""

from unittest.mock import MagicMock

import pytest

from src.services.flow_builder.modules.flow_methods import FlowMethodFactory


class TestFlowMethodFactoryCreateStartingPoint:
    """Tests for FlowMethodFactory.create_starting_point_crew_method."""

    def _make_task(self, role="Agent"):
        task = MagicMock()
        task.description = "Do task"
        task.agent = MagicMock()
        task.agent.role = role
        task.agent.tools = []
        task.agent.llm = None
        task.agent._kasal_memory_disabled = False
        task.expected_output = "done"
        task.context = []
        return task

    def test_creates_callable(self):
        tasks = [self._make_task()]
        create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=tasks,
            crew_name="Test Crew",
            callbacks={"job_id": "job-1"},
            group_context=None,
            create_execution_callbacks=create_callbacks,
        )

        assert callable(method)
        assert method.__name__ == "starting_point_0"

    def test_method_name_set_on_wrapped(self):
        tasks = [self._make_task()]
        create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_1",
            task_list=tasks,
            crew_name="Crew",
            callbacks={},
            group_context=None,
            create_execution_callbacks=create_callbacks,
        )

        assert method.__name__ == "starting_point_1"
        assert method._meth.__name__ == "starting_point_1"


class TestFlowMethodFactoryCreateListenerMethod:
    """Tests for FlowMethodFactory.create_listener_method."""

    def _make_task(self, role="Listener Agent"):
        task = MagicMock()
        task.description = "Listen task"
        task.agent = MagicMock()
        task.agent.role = role
        task.agent.tools = []
        task.agent.llm = None
        task.agent._kasal_memory_disabled = False
        task.expected_output = "result"
        return task

    def test_creates_callable_with_method_condition(self):
        tasks = [self._make_task()]
        create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_0",
            listener_tasks=tasks,
            method_condition="starting_point_0",
            condition_type="NONE",
            callbacks={"job_id": "job-1"},
            group_context=None,
            create_execution_callbacks=create_callbacks,
        )

        assert callable(method)
        assert method.__name__ == "listener_0"

    def test_method_name_set_on_wrapped(self):
        tasks = [self._make_task()]
        create_callbacks = MagicMock(return_value=(MagicMock(), MagicMock()))

        method = FlowMethodFactory.create_listener_method(
            method_name="listener_1",
            listener_tasks=tasks,
            method_condition="starting_point_0",
            condition_type="AND",
            callbacks={},
            group_context=None,
            create_execution_callbacks=create_callbacks,
        )

        assert method.__name__ == "listener_1"
        assert method._meth.__name__ == "listener_1"


class TestFlowMethodFactoryCreateSkippedCrew:
    """Tests for FlowMethodFactory.create_skipped_crew_method."""

    def test_starting_point_stub_created(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Skip Crew",
            crew_sequence=0,
            is_starting_point=True,
            checkpoint_output="previous result",
        )
        assert callable(method)
        assert method.__name__ == "starting_point_0"

    def test_listener_stub_created(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_0",
            crew_name="Skip Listener",
            crew_sequence=1,
            is_starting_point=False,
            method_condition="starting_point_0",
        )
        assert callable(method)
        assert method.__name__ == "listener_0"

    @pytest.mark.asyncio
    async def test_starting_point_stub_returns_checkpoint_output(self):
        checkpoint = "checkpoint data"
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew",
            crew_sequence=0,
            is_starting_point=True,
            checkpoint_output=checkpoint,
        )

        mock_self = MagicMock()
        mock_self.state = {}
        result = await method._meth(mock_self)
        assert result == checkpoint

    @pytest.mark.asyncio
    async def test_starting_point_stub_no_checkpoint_uses_placeholder(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew",
            crew_sequence=0,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self.state = {}
        mock_self._method_outputs = {}
        result = await method._meth(mock_self)
        # Falls back to placeholder dict
        assert isinstance(result, dict) or result is not None

    @pytest.mark.asyncio
    async def test_starting_point_stub_reads_from_state_dict(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="My Crew",
            crew_sequence=0,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self.state = {"starting_point_0": "state data"}
        mock_self._method_outputs = {}
        result = await method._meth(mock_self)
        assert result == "state data"

    @pytest.mark.asyncio
    async def test_starting_point_stub_reads_from_state_crew_name(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="My Crew",
            crew_sequence=0,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self.state = {"My Crew": "crew state data"}
        mock_self._method_outputs = {}
        result = await method._meth(mock_self)
        assert result == "crew state data"

    @pytest.mark.asyncio
    async def test_listener_stub_returns_checkpoint_output(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_1",
            crew_name="Listener",
            crew_sequence=1,
            is_starting_point=False,
            method_condition="starting_point_0",
            checkpoint_output="listener checkpoint",
        )

        mock_self = MagicMock()
        mock_self.state = {}
        result = await method._meth(mock_self, previous_output=None)
        assert result == "listener checkpoint"

    @pytest.mark.asyncio
    async def test_listener_stub_falls_back_to_previous_output(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_1",
            crew_name="Listener",
            crew_sequence=1,
            is_starting_point=False,
            method_condition="starting_point_0",
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self.state = {}
        mock_self._method_outputs = {}
        result = await method._meth(mock_self, previous_output="fallback output")
        assert result == "fallback output"

    @pytest.mark.asyncio
    async def test_listener_stub_no_output_uses_placeholder(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_1",
            crew_name="Listener",
            crew_sequence=1,
            is_starting_point=False,
            method_condition="starting_point_0",
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self.state = {}
        mock_self._method_outputs = {}
        result = await method._meth(mock_self, previous_output=None)
        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_starting_point_reads_from_method_outputs(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew",
            crew_sequence=0,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self._method_outputs = {"starting_point_0": "from_persist"}
        mock_self.state = {}
        result = await method._meth(mock_self)
        assert result == "from_persist"

    @pytest.mark.asyncio
    async def test_starting_point_reads_crew_sequence_key_from_state(self):
        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew",
            crew_sequence=3,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_self = MagicMock()
        mock_self._method_outputs = {}
        mock_self.state = {"crew_3_output": "seq data"}
        result = await method._meth(mock_self)
        assert result == "seq data"
