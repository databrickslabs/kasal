"""BackendFlow.kickoff: result shapes, resume, pause, config merge and failure paths."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.backend_flow import BackendFlow
from src.services.flow_builder.exceptions import FlowPausedForApprovalException


class TestKickoff:
    """Tests for the synchronous kickoff() path."""

    def _setup_bf(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        bf._config = {"callbacks": {}}
        return bf

    @pytest.mark.asyncio
    async def test_kickoff_success_dict_result(self):
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value={"result": "ok"})
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_kickoff_state_id_dict(self):
        """State is a dict with 'id' key."""
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="ok")

        # Dict-like state
        state = {"id": "state-id-from-dict"}
        mock_crewai_flow.state = state

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["flow_uuid"] == "state-id-from-dict"

    @pytest.mark.asyncio
    async def test_kickoff_flow_paused_reraise(self):
        bf = self._setup_bf()

        pause_exc = FlowPausedForApprovalException(
            approval_id="a",
            gate_node_id="g",
            message="pause",
            execution_id="e",
            crew_sequence=0,
        )
        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(side_effect=pause_exc)

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            with pytest.raises(FlowPausedForApprovalException):
                await bf.kickoff()

    @pytest.mark.asyncio
    async def test_kickoff_kickoff_error_returns_failure(self):
        """kickoff() wraps kickoff errors in a failure dict - does not re-raise."""
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(
            side_effect=RuntimeError("kick error")
        )

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["success"] is False
        assert "kick error" in result["error"]

    @pytest.mark.asyncio
    async def test_kickoff_flow_create_fails_returns_failure(self):
        bf = self._setup_bf()

        with patch.object(
            bf, "flow", new=AsyncMock(side_effect=RuntimeError("create fail"))
        ):
            result = await bf.kickoff()

        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_kickoff_no_start_methods_returns_failure(self):
        bf = self._setup_bf()

        # Create a flow with no starting_point_ methods
        class EmptyFlow:
            def some_method(self):
                pass

        mock_crewai_flow = EmptyFlow()

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["success"] is False
        assert "No start methods" in result["error"]

    @pytest.mark.asyncio
    async def test_kickoff_resume_flow_uuid_passed(self):
        bf = self._setup_bf()
        bf._config["resume_from_flow_uuid"] = "resume-x"

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="done")
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            await bf.kickoff()

        # Should pass inputs with id=resume-x
        mock_crewai_flow.kickoff_async.assert_called_once_with(
            inputs={"id": "resume-x"}
        )

    @pytest.mark.asyncio
    async def test_kickoff_result_is_none_continues(self):
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=None)
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["success"] is True
        assert result["result"] is None

    @pytest.mark.asyncio
    async def test_kickoff_result_string(self):
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="string output")
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["result"] == "string output"

    @pytest.mark.asyncio
    async def test_kickoff_result_to_dict(self):
        bf = self._setup_bf()

        class HasToDict:
            def to_dict(self):
                return {"to_dict": True}

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=HasToDict())
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["result"] == {"to_dict": True}

    @pytest.mark.asyncio
    async def test_kickoff_outer_exception_returns_failure(self):
        bf = self._setup_bf()
        bf._flow_data = None
        bf._config = {}  # No nodes, no repo to load

        result = await bf.kickoff()

        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_kickoff_unsaved_flow_from_config(self):
        bf = BackendFlow(job_id="job-1", flow_id=None)
        bf._flow_data = None
        bf._config = {
            "nodes": [{"id": "n1"}],
            "edges": [],
            "flow_config": {},
        }

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="done")
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            await bf.kickoff()

        assert bf._flow_data is not None

    @pytest.mark.asyncio
    async def test_kickoff_saved_flow_load_fails_returns_failure(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf._flow_data = None
        bf._config = {}
        bf._repositories = {"flow": None}

        result = await bf.kickoff()

        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_kickoff_merges_config_flow_config(self):
        bf = self._setup_bf()
        bf._config = {
            "callbacks": {},
            "flow_config": {"startingPoints": [{"nodeId": "sp1"}]},
            "nodes": [{"id": "n1"}],
            "edges": [{"source": "n0", "target": "n1"}],
        }
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.starting_point_0 = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="ok")
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.db.session._request_session"),
        ):
            await bf.kickoff()

        # flow_data should have been updated from config
        assert bf._flow_data["flow_config"] == {"startingPoints": [{"nodeId": "sp1"}]}


class TestConversationalTurn:
    """kickoff() is the path production takes, so a turn must be whole on it."""

    def _setup(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        bf._config = {"callbacks": {}}
        engine_flow = MagicMock()
        engine_flow.starting_point_0 = MagicMock()
        engine_flow.kickoff_async = AsyncMock(return_value="ran")
        engine_flow.state = None
        return bf, engine_flow

    @pytest.mark.asyncio
    async def test_kickoff_puts_this_turns_outcome_into_state(self):
        bf, engine_flow = self._setup()

        async def choose(_engine_flow):
            bf._turn_outcome = "report"

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=engine_flow)),
            patch.object(bf, "_narrow_to_outcome", new=AsyncMock(side_effect=choose)),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["success"] is True
        inputs = engine_flow.kickoff_async.await_args.kwargs["inputs"]
        assert inputs["last_outcome"] == "report"

    @pytest.mark.asyncio
    async def test_a_turn_answered_from_state_closes_once(self):
        bf, engine_flow = self._setup()

        async def answer_from_state(_engine_flow):
            bf._state_answer = "from state"

        close_turn = AsyncMock()
        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=engine_flow)),
            patch.object(
                bf, "_narrow_to_outcome", new=AsyncMock(side_effect=answer_from_state)
            ),
            patch.object(bf, "_close_turn", new=close_turn),
            patch("src.db.session._request_session"),
        ):
            result = await bf.kickoff()

        assert result["result"] == "from state"
        engine_flow.kickoff_async.assert_not_awaited()
        close_turn.assert_awaited_once_with(engine_flow, "from state")


def test_kickoff_is_the_only_way_to_run_a_backend_flow():
    """``kickoff_async`` had no production caller and its own copy of the turn
    steps, so a fix to the path runs actually take could miss it (or land only
    there). It is gone; ``kickoff`` is the one entry, and the one that carries
    ``last_outcome`` (``test_kickoff_puts_this_turns_outcome_into_state``)."""
    assert callable(getattr(BackendFlow, "kickoff", None))
    for removed in ("kickoff_async", "_execute_async", "_kickoff_sync"):
        assert not hasattr(BackendFlow, removed), removed
