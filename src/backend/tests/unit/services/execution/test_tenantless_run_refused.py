"""A crew or flow run handed no teamspace is refused, parent and child.

The parent does not start it: the run ends FAILED with a message that says
why, no run slot is taken, and no subprocess or queue is created. The child
raises ``RunTenantError`` should a payload without one reach it anyway.
Before this, both parents logged "SECURITY: No group_context provided" and
spawned the run, and both children logged and carried on.
"""

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.services.execution.run_tenant import RunTenantError
from src.utils.user_context import GroupContext

#: Contexts that name no teamspace: none at all, no group ids, an empty id.
_NO_TEAMSPACE = [
    pytest.param(None, id="no-context"),
    pytest.param(GroupContext(group_ids=[]), id="no-group-ids"),
    pytest.param(SimpleNamespace(primary_group_id=""), id="empty-group-id"),
]

_LOG = logging.getLogger("test_tenantless_run_refused")


def _no_spawn_context() -> MagicMock:
    """A multiprocessing context whose every use fails the test at once."""
    ctx = MagicMock()
    ctx.Process.side_effect = AssertionError("a subprocess was spawned")
    ctx.Queue.side_effect = AssertionError("a run queue was created")
    return ctx


def _crew_executor():
    from src.services.agent_builder.process_executor import ProcessCrewExecutor

    executor = ProcessCrewExecutor()
    executor._ctx = _no_spawn_context()
    return executor


def _flow_executor():
    from src.services.flow_builder.process_executor import ProcessFlowExecutor

    executor = ProcessFlowExecutor()
    executor._ctx = _no_spawn_context()
    return executor


@pytest.mark.asyncio
@pytest.mark.parametrize("group_context", _NO_TEAMSPACE)
async def test_crew_parent_refuses_a_run_with_no_teamspace(group_context):
    executor = _crew_executor()
    with patch(
        "src.services.agent_builder.process_executor.run_admission"
    ) as admission:
        admission.slot.side_effect = AssertionError("a run slot was taken")
        result = await executor.run_crew_isolated(
            "exec-crew", {"agents": []}, group_context
        )

    assert result["status"] == "FAILED"
    assert result["execution_id"] == "exec-crew"
    assert "no teamspace" in result["error"]
    admission.slot.assert_not_called()
    executor._ctx.Process.assert_not_called()
    executor._ctx.Queue.assert_not_called()
    assert executor._metrics["total_executions"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("group_context", _NO_TEAMSPACE)
async def test_flow_parent_refuses_a_run_with_no_teamspace(group_context):
    executor = _flow_executor()
    with patch("src.services.flow_builder.process_executor.run_admission") as admission:
        admission.slot.side_effect = AssertionError("a run slot was taken")
        result = await executor.run_flow_isolated(
            "exec-flow", {"nodes": []}, group_context
        )

    assert result["status"] == "FAILED"
    assert result["execution_id"] == "exec-flow"
    assert "no teamspace" in result["error"]
    admission.slot.assert_not_called()
    executor._ctx.Process.assert_not_called()
    executor._ctx.Queue.assert_not_called()
    assert executor._metrics["total_executions"] == 0


def test_crew_child_raises_when_the_payload_names_no_teamspace():
    from src.services.agent_builder.crew_child_run import adopt_crew_group_context

    with pytest.raises(RunTenantError, match="no teamspace"):
        adopt_crew_group_context({"agents": []}, None, _LOG)


def test_flow_child_raises_when_handed_no_context():
    from src.services.flow_builder.flow_child_run import adopt_group_context

    with pytest.raises(RunTenantError, match="no teamspace"):
        adopt_group_context(None, {}, _LOG)
