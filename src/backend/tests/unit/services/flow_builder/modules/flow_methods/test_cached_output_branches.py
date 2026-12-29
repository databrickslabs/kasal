"""create_skipped_crew_method's cached-output branches and the HITL gate method's structure."""

from unittest.mock import MagicMock

import pytest


class TestGetCachedOutputBranches:
    """Tests for the get_cached_output helper inside create_skipped_crew_method."""

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_uses_method_outputs(self):
        """_method_outputs contains the method key -> returns that."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew A",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}
        mock_flow._method_outputs = {"starting_point_0": "from_persist"}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert result == "from_persist"

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_uses_state_method_key(self):
        """state dict has method_name key -> returns that."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew A",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {"starting_point_0": "from_state_method"}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert result == "from_state_method"

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_uses_state_crew_key(self):
        """state dict has crew_name key -> returns that."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew Alpha",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {"Crew Alpha": "from_state_crew"}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert result == "from_state_crew"

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_uses_seq_key(self):
        """state dict has crew_{seq}_output key -> returns that."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew B",
            crew_sequence=3,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {"crew_3_output": "from_seq_key"}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert result == "from_seq_key"

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_uses_output_key(self):
        """state dict has {method}_output key -> returns that."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="my_method",
            crew_name="Crew C",
            crew_sequence=2,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {"my_method_output": "from_output_key"}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert result == "from_output_key"

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_uses_previous_output_key(self):
        """state dict has 'previous_output' key -> returns that."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew D",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {"previous_output": "from_prev_key"}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert result == "from_prev_key"

    @pytest.mark.asyncio
    async def test_skipped_starting_no_checkpoint_returns_placeholder(self):
        """No sources available -> returns placeholder dict."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew E",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert isinstance(result, dict)
        assert result.get("status") == "skipped"

    @pytest.mark.asyncio
    async def test_skipped_listener_uses_previous_output_fallback(self):
        """Listener skipped method: no checkpoint, no state -> uses prev output."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_0",
            crew_name="Listener Crew",
            crew_sequence=2,
            is_starting_point=False,
            method_condition="starting_point_0",
            condition_type="NONE",
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow, "prev_fallback_data")
        assert result == "prev_fallback_data"

    @pytest.mark.asyncio
    async def test_skipped_starting_stores_in_state(self):
        """Verify result is stored in flow state for downstream use."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew F",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output="Checkpoint data",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        await inner_func(mock_flow)

        # State should be updated
        assert mock_flow.state.get("starting_point_0") == "Checkpoint data"
        assert mock_flow.state.get("Crew F") == "Checkpoint data"

    @pytest.mark.asyncio
    async def test_skipped_listener_stores_in_state(self):
        """Listener stub stores checkpoint result in state."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_1",
            crew_name="Listener Crew G",
            crew_sequence=2,
            is_starting_point=False,
            method_condition="starting_point_0",
            condition_type="NONE",
            checkpoint_output="Listener checkpoint data",
        )

        mock_flow = MagicMock()
        mock_flow.state = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        await inner_func(mock_flow, "prev_output")

        assert mock_flow.state.get("listener_1") == "Listener checkpoint data"
        assert mock_flow.state.get("previous_output") == "Listener checkpoint data"

    @pytest.mark.asyncio
    async def test_skipped_listener_no_checkpoint_no_prev_returns_placeholder(self):
        """Listener with nothing -> returns placeholder dict."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="listener_0",
            crew_name="Listener H",
            crew_sequence=2,
            is_starting_point=False,
            method_condition="starting_point_0",
            condition_type="NONE",
            checkpoint_output=None,
        )

        mock_flow = MagicMock()
        mock_flow.state = {}
        mock_flow._method_outputs = {}

        inner_func = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        result = await inner_func(mock_flow)
        assert isinstance(result, dict)
        assert result.get("status") == "skipped"

    def test_state_object_based_lookup(self):
        """get_cached_output: object-like state (has attribute named like method)."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_skipped_crew_method(
            method_name="starting_point_0",
            crew_name="Crew ObjState",
            crew_sequence=1,
            is_starting_point=True,
            checkpoint_output=None,
        )
        # Just verify it's callable and has the right name
        assert method.__name__ == "starting_point_0"


class TestCreateHitlGateMethod:
    """Tests for HITL gate method creation."""

    def test_creates_callable_method(self):
        """create_hitl_gate_method returns a callable."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-node-1",
            gate_config={"message": "Please approve", "timeout_seconds": 3600},
            previous_method_name="starting_point_0",
            crew_sequence=1,
            callbacks={"job_id": "test-job-123", "flow_id": "flow-456"},
            group_context=None,
        )
        assert callable(method)

    def test_method_name_set_correctly(self):
        """create_hitl_gate_method sets __name__ correctly."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_check",
            gate_node_id="gate-1",
            gate_config={},
            previous_method_name="starting_point_0",
            crew_sequence=1,
        )
        assert method.__name__ == "hitl_gate_check"

    def test_creates_without_callbacks(self):
        """create_hitl_gate_method works without callbacks."""
        from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={"message": "Approve?"},
            previous_method_name="starting_point_0",
            crew_sequence=1,
        )
        assert callable(method)
