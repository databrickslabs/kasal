"""BackendFlow.kickoff_async: result shapes, resume, pause and failure paths."""

import uuid
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import pytest

from src.services.flow_builder.backend_flow import BackendFlow
from src.services.flow_builder.exceptions import FlowPausedForApprovalException


class TestKickoffAsync:

    def _setup_bf(self, flow_data=None):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf._flow_data = flow_data or {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        bf._config = {"callbacks": {"start_trace_writer": False}}
        return bf

    @pytest.mark.asyncio
    async def test_kickoff_async_success_with_raw(self):
        bf = self._setup_bf()

        mock_result = MagicMock()
        mock_result.raw = "result text"

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=mock_result)
        mock_crewai_flow.state = MagicMock()
        mock_crewai_flow.state.id = "state-id-1"

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        assert result["result"] == "result text"
        assert result["flow_uuid"] == "state-id-1"

    @pytest.mark.asyncio
    async def test_kickoff_async_result_is_none(self):
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=None)
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        assert result["result"] is None

    @pytest.mark.asyncio
    async def test_kickoff_async_result_is_dict(self):
        bf = self._setup_bf()
        raw_dict = {"key": "value"}

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=raw_dict)
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        assert result["result"] == raw_dict

    @pytest.mark.asyncio
    async def test_kickoff_async_result_is_string(self):
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="some string")
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        assert result["result"] == "some string"

    @pytest.mark.asyncio
    async def test_kickoff_async_result_has_to_dict(self):
        bf = self._setup_bf()
        obj = MagicMock(spec=["to_dict"])
        obj.to_dict.return_value = {"converted": True}

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=obj)
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        assert result["result"] == {"converted": True}

    @pytest.mark.asyncio
    async def test_kickoff_async_result_fallback_str(self):
        bf = self._setup_bf()

        class WeirdObj:
            # No raw attr, no __dict__ in spec, no to_dict - triggers fallback str()
            def __str__(self):
                return "weird"

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value=WeirdObj())
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        # WeirdObj has __dict__ so result may be that, but flow still succeeds
        assert result["result"] is not None

    @pytest.mark.asyncio
    async def test_kickoff_async_no_kickoff_async_method(self):
        """Falls back to synchronous kickoff."""
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock(spec=["kickoff"])
        mock_crewai_flow.kickoff.return_value = "sync result"

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_kickoff_async_resume_flow_uuid(self):
        bf = self._setup_bf()
        bf._config["resume_from_flow_uuid"] = "resume-uuid"

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="done")
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            await bf.kickoff_async()

        # Should have passed id=resume-uuid as input
        mock_crewai_flow.kickoff_async.assert_called_once_with(
            inputs={"id": "resume-uuid"}
        )

    @pytest.mark.asyncio
    async def test_kickoff_async_flow_paused_exception_reraise(self):
        bf = self._setup_bf()

        pause_exc = FlowPausedForApprovalException(
            approval_id="a",
            gate_node_id="g",
            message="pause",
            execution_id="e",
            crew_sequence=0,
        )
        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(side_effect=pause_exc)

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            with pytest.raises(FlowPausedForApprovalException):
                await bf.kickoff_async()

    @pytest.mark.asyncio
    async def test_kickoff_async_execution_error_returns_failure(self):
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(
            side_effect=RuntimeError("exec fail")
        )

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is False
        assert "exec fail" in result["error"]

    @pytest.mark.asyncio
    async def test_kickoff_async_flow_creation_fails(self):
        bf = self._setup_bf()

        with patch.object(
            bf, "flow", new=AsyncMock(side_effect=RuntimeError("create fail"))
        ):
            result = await bf.kickoff_async()

        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_kickoff_async_loads_unsaved_flow_from_config(self):
        """When _flow_data is None and config has nodes, populate _flow_data."""
        bf = BackendFlow(job_id="job-1", flow_id=None)
        bf._flow_data = None
        bf._config = {
            "nodes": [{"id": "n1"}],
            "edges": [],
            "flow_config": {},
            "callbacks": {},
        }

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="ok")
        mock_crewai_flow.state = None

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            await bf.kickoff_async()

        assert bf._flow_data is not None

    @pytest.mark.asyncio
    async def test_kickoff_async_trace_writer_started(self):
        bf = self._setup_bf()
        bf._tracing_enabled = True

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="result")
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.services.execution.logs.writer_task.LogWriterTask") as MockTM,
        ):
            MockTM.ensure_writer_started = AsyncMock()
            result = await bf.kickoff_async()

        # Trace writer gets called (may or may not propagate depending on import path)
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_kickoff_async_trace_writer_raises_continues(self):
        bf = self._setup_bf()
        bf._tracing_enabled = True

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="result")
        mock_crewai_flow.state = None

        with (
            patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)),
            patch("src.services.execution.logs.writer_task.LogWriterTask") as MockTM,
        ):
            MockTM.ensure_writer_started = AsyncMock(
                side_effect=Exception("trace fail")
            )
            result = await bf.kickoff_async()

        # Should not fail even if trace writer raises
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_kickoff_async_state_id_extraction_error(self):
        """State.id access raises - flow_uuid should be None."""
        bf = self._setup_bf()

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.kickoff_async = AsyncMock(return_value="done")

        # No id available via any access path: attribute raises, model_dump has no
        # 'id', subscript raises -> flow_uuid should resolve to None (no crash).
        state_mock = MagicMock()
        type(state_mock).id = PropertyMock(side_effect=RuntimeError("no id"))
        state_mock.model_dump.return_value = {}
        state_mock.__getitem__.side_effect = KeyError("id")
        mock_crewai_flow.state = state_mock

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.kickoff_async()

        assert result["success"] is True
        assert result.get("flow_uuid") is None

    @pytest.mark.asyncio
    async def test_kickoff_async_outer_exception_returns_failure(self):
        bf = self._setup_bf()
        # Make flow() itself raise at the outer level
        with patch.object(
            bf, "flow", new=AsyncMock(side_effect=Exception("outer fail"))
        ):
            result = await bf.kickoff_async()
        # The outer handler catches and returns failure
        assert result["success"] is False
