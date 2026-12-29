"""run_flow_execution and flow-execution lookups: config sources, resume, and error paths."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.kasal_service import KasalExecutionService

from .support import make_group_context


@pytest.mark.asyncio
async def test_run_flow_execution_no_flow_id_no_nodes():
    svc = KasalExecutionService()

    with patch(
        "src.services.execution.kasal_service.ExecutionStatusService.update_status",
        new_callable=AsyncMock,
    ):
        result = await svc.run_flow_execution(flow_id=None, nodes=None, job_id="j1")

    assert result["success"] is False
    assert "Either flow_id or nodes must be provided" in result["error"]


@pytest.mark.asyncio
async def test_run_flow_execution_with_nodes_directly():
    svc = KasalExecutionService()
    nodes = [{"id": "n1", "type": "crewNode"}]
    edges = [{"id": "e1", "source": "n1", "target": "n2"}]

    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(return_value={"success": True, "job_id": "j1"})

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        result = await svc.run_flow_execution(nodes=nodes, edges=edges, job_id="j1")

    assert result["success"] is True


@pytest.mark.asyncio
async def test_run_flow_execution_with_group_context():
    svc = KasalExecutionService()
    group_ctx = make_group_context()
    nodes = [{"id": "n1"}]

    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(return_value={"success": True, "job_id": "j2"})

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    import src.utils.user_context as user_ctx_mod

    getattr(user_ctx_mod.UserContext, "set_group_context", None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
        patch.object(user_ctx_mod.UserContext, "set_group_context", MagicMock()),
    ):
        result = await svc.run_flow_execution(
            nodes=nodes, job_id="j2", group_context=group_ctx
        )

    assert result["success"] is True


@pytest.mark.asyncio
async def test_run_flow_execution_flow_service_error():
    svc = KasalExecutionService()
    nodes = [{"id": "n1"}]

    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(side_effect=RuntimeError("flow crash"))

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.run_flow_execution(nodes=nodes, job_id="j3")

    assert result["success"] is False
    assert "flow crash" in result["error"]


@pytest.mark.asyncio
async def test_run_flow_execution_no_job_id_generates_one():
    svc = KasalExecutionService()
    nodes = [{"id": "n1"}]

    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(return_value={"success": True})

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        result = await svc.run_flow_execution(nodes=nodes, job_id=None)

    assert result["success"] is True


@pytest.mark.asyncio
async def test_run_flow_execution_with_flow_id_loads_from_repo():
    svc = KasalExecutionService()
    flow_id = str(uuid.uuid4())

    mock_flow = MagicMock()
    mock_flow.nodes = [{"id": "n1"}]
    mock_flow.edges = [{"id": "e1"}]
    mock_flow.flow_config = {"type": "default"}

    mock_flow_repo_instance = AsyncMock()
    mock_flow_repo_instance.get_flow_for_execution = AsyncMock(return_value=mock_flow)

    mock_db_session = AsyncMock()
    mock_db_session.__aenter__ = AsyncMock(return_value=mock_db_session)
    mock_db_session.__aexit__ = AsyncMock(return_value=None)

    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(return_value={"success": True})

    mock_exec_session = AsyncMock()
    mock_exec_session.__aenter__ = AsyncMock(return_value=mock_exec_session)
    mock_exec_session.__aexit__ = AsyncMock(return_value=None)

    call_count = [0]

    def get_session():
        call_count[0] += 1
        if call_count[0] == 1:
            return mock_db_session
        return mock_exec_session

    # Flows are read through FlowService.get_flow_for_execution (their owning domain).
    import src.services.flow_builder.flow_service as flow_svc_mod

    orig_flow_repo = flow_svc_mod.FlowService
    flow_svc_mod.FlowService = lambda s: mock_flow_repo_instance

    try:
        with (
            patch(
                "src.services.execution.kasal_flow_runs.routed_scoped_session",
                side_effect=get_session,
            ),
            patch(
                "src.services.execution.kasal_flow_runs.KasalFlowService",
                return_value=mock_flow_svc,
            ),
        ):
            await svc.run_flow_execution(flow_id=flow_id, job_id="j4")
    finally:
        flow_svc_mod.FlowService = orig_flow_repo


@pytest.mark.asyncio
async def test_run_flow_execution_with_flow_id_not_found():
    svc = KasalExecutionService()
    flow_id = str(uuid.uuid4())

    mock_flow_repo_instance = AsyncMock()
    mock_flow_repo_instance.get_flow_for_execution = AsyncMock(return_value=None)

    mock_db_session = AsyncMock()
    mock_db_session.__aenter__ = AsyncMock(return_value=mock_db_session)
    mock_db_session.__aexit__ = AsyncMock(return_value=None)

    # Flows are read through FlowService.get_flow_for_execution (their owning domain).
    import src.services.flow_builder.flow_service as flow_svc_mod

    orig_flow_repo = flow_svc_mod.FlowService
    flow_svc_mod.FlowService = lambda s: mock_flow_repo_instance

    try:
        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_db_session,
        ):
            result = await svc.run_flow_execution(flow_id=flow_id, job_id="j5")
    finally:
        flow_svc_mod.FlowService = orig_flow_repo

    assert result["success"] is False
    assert "not found" in result["error"]


@pytest.mark.asyncio
async def test_run_flow_execution_with_resume_params():
    svc = KasalExecutionService()
    nodes = [{"id": "n1"}]
    config = {
        "resume_from_flow_uuid": "flow-uuid-123",
        "resume_from_execution_id": 42,
        "resume_from_crew_sequence": 2,
    }

    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(return_value={"success": True})

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        result = await svc.run_flow_execution(nodes=nodes, job_id="j6", config=config)

    assert result["success"] is True


@pytest.mark.asyncio
async def test_run_flow_execution_unexpected_outer_exception():
    """Test the outer exception handler in run_flow_execution."""
    svc = KasalExecutionService()
    nodes = [{"id": "n1"}]

    # Cause exception inside the inner try block (flow service raises)
    mock_flow_svc = AsyncMock()
    mock_flow_svc.run_flow = AsyncMock(side_effect=RuntimeError("inner crash"))

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.run_flow_execution(nodes=nodes, job_id="j7")

    # The inner exception handler returns success=False
    assert result["success"] is False
    assert "inner crash" in result["error"]


@pytest.mark.asyncio
async def test_get_flow_execution():
    svc = KasalExecutionService()

    mock_flow_svc = AsyncMock()
    mock_flow_svc.get_flow_execution = AsyncMock(return_value={"id": 1})

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        result = await svc.get_flow_execution(1)

    assert result["id"] == 1


@pytest.mark.asyncio
async def test_get_flow_execution_error():
    svc = KasalExecutionService()

    mock_flow_svc = AsyncMock()
    mock_flow_svc.get_flow_execution = AsyncMock(side_effect=RuntimeError("not found"))

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        with pytest.raises(RuntimeError):
            await svc.get_flow_execution(99)


@pytest.mark.asyncio
async def test_get_flow_executions_by_flow():
    svc = KasalExecutionService()

    mock_flow_svc = AsyncMock()
    mock_flow_svc.get_flow_executions_by_flow = AsyncMock(
        return_value={"executions": []}
    )

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        result = await svc.get_flow_executions_by_flow("flow-1")

    assert result is not None


@pytest.mark.asyncio
async def test_get_flow_executions_by_flow_error():
    svc = KasalExecutionService()

    mock_flow_svc = AsyncMock()
    mock_flow_svc.get_flow_executions_by_flow = AsyncMock(
        side_effect=RuntimeError("crash")
    )

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_flow_runs.KasalFlowService",
            return_value=mock_flow_svc,
        ),
    ):
        with pytest.raises(RuntimeError):
            await svc.get_flow_executions_by_flow("flow-1")
