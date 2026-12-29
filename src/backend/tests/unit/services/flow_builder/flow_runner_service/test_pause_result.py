"""A HITL pause hands back the same result keys on the saved and unsaved paths."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.services.flow_builder.exceptions import FlowPausedForApprovalException
from src.services.flow_builder.flow_runner_service import FlowRunnerService

MODULE = "src.services.flow_builder.flow_runner_service"

PAUSE_KEYS = {
    "success": True,
    "paused_for_approval": True,
    "hitl_paused": True,
    "approval_id": 7,
    "gate_node_id": "gate-1",
    "message": "Approve the plan",
    "execution_id": 1,
    "flow_uuid": "flow-uuid-1",
    "crew_sequence": 2,
}


def _pause() -> FlowPausedForApprovalException:
    return FlowPausedForApprovalException(
        approval_id=7,
        gate_node_id="gate-1",
        message="Approve the plan",
        execution_id="1",
        crew_sequence=2,
        flow_uuid="flow-uuid-1",
    )


async def _run_unsaved(service: FlowRunnerService) -> dict:
    return await service._run_dynamic_flow(
        1, "job-1", {"nodes": [{"id": "n1"}], "edges": [], "flow_config": {}}
    )


async def _run_saved(service: FlowRunnerService) -> dict:
    return await service._run_flow_execution(
        1, uuid.uuid4(), "job-1", {"nodes": [{"id": "n1"}], "flow_config": {}}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("run", [_run_unsaved, _run_saved], ids=["unsaved", "saved"])
async def test_a_pause_hands_back_the_same_keys_on_both_paths(run):
    session_cm = MagicMock()
    session_cm.__aenter__ = AsyncMock(return_value=MagicMock())
    session_cm.__aexit__ = AsyncMock(return_value=None)
    backend_flow = MagicMock()
    backend_flow.load_flow = AsyncMock(
        return_value={"nodes": [], "edges": [], "flow_config": {}}
    )
    backend_flow.kickoff = AsyncMock(side_effect=_pause())
    with (
        patch(f"{MODULE}._smart_db_session", return_value=session_cm),
        patch(f"{MODULE}.FlowExecutionService") as execution_service,
        patch(f"{MODULE}.BackendFlow", return_value=backend_flow),
        # The unsaved path imports it where it is built.
        patch(
            "src.services.flow_builder.backend_flow.BackendFlow",
            return_value=backend_flow,
        ),
        patch("src.services.execution.history.ExecutionHistoryService") as history,
        patch("src.services.settings.api_keys.ApiKeysService"),
        patch("os.makedirs"),
    ):
        execution_service.return_value.update_execution_status = AsyncMock()
        history.return_value.set_checkpoint_active = AsyncMock()
        result = await run(FlowRunnerService(MagicMock(spec=AsyncSession)))

    assert result == PAUSE_KEYS
