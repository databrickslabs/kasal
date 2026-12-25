"""Regressions in how ``prepare_and_run_crew`` builds a crew's payload.

1. A failed database read fell back to the YAML by APPENDING it to the list it
   was building, so every agent and task read before the failure ran twice. The
   realistic case is the read session failing as it closes, after the loop.
2. The fill-in reads rebound the method's own ``session`` parameter, so the
   engine was handed the fill-in session (already closed) instead of the
   caller's, and the caller's session never reached the engine.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.execution import CrewConfig
from src.services.execution.kasal_service import KasalExecutionService
from src.utils.user_context import GroupContext

MODULE = "src.services.execution.kasal_service"
CTX = GroupContext(group_ids=["g1"])


class _ReadSession:
    """Stands in for ``routed_scoped_session()``; can fail as it closes."""

    def __init__(self, session: object, fail_on_exit: bool) -> None:
        self.session = session
        self.fail_on_exit = fail_on_exit

    async def __aenter__(self) -> object:
        return self.session

    async def __aexit__(self, *exc: object) -> bool:
        if self.fail_on_exit:
            raise RuntimeError("connection lost on commit")
        return False


def _config() -> CrewConfig:
    return CrewConfig(
        model="gpt-4",
        agents_yaml={
            "agent_1": {"role": "Researcher"},
            "agent_2": {"role": "Writer"},
        },
        tasks_yaml={
            "task_1": {"description": "research"},
            "task_2": {"description": "write"},
        },
    )


async def _run(read_session: object, fail_on_exit: bool, caller_session: object):
    engine = MagicMock()
    engine.run_execution = AsyncMock()
    with (
        patch(f"{MODULE}.EngineFactory.get_engine", AsyncMock(return_value=engine)),
        patch(
            f"{MODULE}.routed_scoped_session",
            lambda: _ReadSession(read_session, fail_on_exit),
        ),
        patch(f"{MODULE}.AgentService"),
        patch(f"{MODULE}.TaskService"),
        patch(f"{MODULE}.agent_for_run", AsyncMock(return_value=None)),
        patch(f"{MODULE}.task_for_run", AsyncMock(return_value=None)),
        patch(f"{MODULE}.ExecutionStatusService.update_status", AsyncMock()),
    ):
        await KasalExecutionService().prepare_and_run_crew(
            "exec-1", _config(), CTX, caller_session
        )
    return engine.run_execution.call_args.args


@pytest.mark.asyncio
async def test_a_read_that_fails_on_close_runs_each_agent_and_task_once():
    _, execution_config, _, _ = await _run(
        object(), fail_on_exit=True, caller_session=None
    )

    assert [a["id"] for a in execution_config["agents"]] == ["agent_1", "agent_2"]
    assert [t["id"] for t in execution_config["tasks"]] == ["task_1", "task_2"]


@pytest.mark.asyncio
async def test_the_engine_gets_the_callers_session_not_the_fill_in_one():
    caller_session, read_session = object(), object()

    args = await _run(read_session, fail_on_exit=False, caller_session=caller_session)

    assert args[3] is caller_session


@pytest.mark.asyncio
async def test_without_a_caller_session_the_engine_gets_none_to_acquire_its_own():
    args = await _run(object(), fail_on_exit=False, caller_session=None)

    assert args[3] is None
