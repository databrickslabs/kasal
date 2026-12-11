"""A trigger event runs its saved crew with the settings saved on the crew.

The consumer builds the run through ``catalog.crew_run_config``, the projection
every launcher of a saved crew shares. So a hierarchical crew with a manager
model and reasoning on runs that way from an event; a crew that lost a row, and
an event whose inputs name an engine setting, are dead-lettered with the reason
and start nothing.

Real catalog services over a real SQLite database; only the run record, the
launch and the queue bookkeeping are mocked.
"""

import pytest
import pytest_asyncio

from src.services.catalog.crew_run_config import ENGINE_INPUT_KEYS
from tests.unit.services.catalog.crew_workspaces import (
    A_CREW,
    A_WRITE,
    HIERARCHICAL_WITH_REASONING,
    HIERARCHICAL_WITH_REASONING_INPUTS,
    A,
    delete_task,
    save_on_crew,
    seeded_database,
)
from tests.unit.services.triggers.test_queue_consumer_crew_workspace import _dispatch


@pytest_asyncio.fixture
async def db():
    async with seeded_database() as maker:
        yield maker


def _dead_letter_reason(mocks) -> str:
    """Nothing started, and the row is dead (not requeued) with a reason."""
    mocks["record"].assert_not_awaited()
    mocks["run"].assert_not_awaited()
    mocks["repo"].mark_dispatched.assert_not_awaited()
    mocks["repo"].requeue.assert_not_awaited()
    failed = mocks["repo"].mark_failed
    failed.assert_awaited_once()
    assert failed.await_args.kwargs.get("dead") is True
    return failed.await_args.args[1]


@pytest.mark.asyncio
async def test_a_hierarchical_crew_with_reasoning_runs_that_way(db):
    await save_on_crew(db, **HIERARCHICAL_WITH_REASONING)

    mocks = await _dispatch(db, A, A_CREW, inputs={"topic": "sales"})

    mocks["repo"].mark_dispatched.assert_awaited_once()
    config = mocks["run"].await_args.kwargs["config"]
    assert config.inputs == {"topic": "sales", **HIERARCHICAL_WITH_REASONING_INPUTS}
    assert config.reasoning is True
    assert config.crew_id == str(A_CREW)
    # The run's record carries the same settings.
    stored = mocks["record"].await_args.kwargs["inputs"]["inputs"]
    assert stored["process"] == "hierarchical"
    assert stored["manager_llm"] == "manager-model"


@pytest.mark.asyncio
async def test_reasoning_off_sends_no_reasoning_settings(db):
    # Still saved on the row from when reasoning was on, as the canvas leaves it.
    await save_on_crew(db, **{**HIERARCHICAL_WITH_REASONING, "reasoning": False})

    mocks = await _dispatch(db, A, A_CREW)

    config = mocks["run"].await_args.kwargs["config"]
    assert config.reasoning is False
    assert config.inputs == {"process": "hierarchical", "manager_llm": "manager-model"}


@pytest.mark.asyncio
async def test_a_manager_model_is_not_sent_for_a_sequential_crew(db):
    await save_on_crew(db, manager_llm="manager-model")

    mocks = await _dispatch(db, A, A_CREW)

    assert mocks["run"].await_args.kwargs["config"].inputs == {"process": "sequential"}


@pytest.mark.asyncio
async def test_a_crew_that_lost_a_task_is_dead_lettered_saying_which(db):
    await delete_task(db, A_WRITE)

    reason = _dead_letter_reason(await _dispatch(db, A, A_CREW))

    assert "cannot be run as it is saved" in reason
    assert f"task {A_WRITE} no longer exists" in reason


@pytest.mark.asyncio
@pytest.mark.parametrize("key", sorted(ENGINE_INPUT_KEYS))
async def test_an_event_input_naming_an_engine_setting_is_dead_lettered(db, key):
    mocks = await _dispatch(db, A, A_CREW, inputs={"topic": "sales", key: "x"})

    reason = _dead_letter_reason(mocks)
    assert key in reason and "engine settings" in reason


@pytest.mark.asyncio
async def test_the_chain_bookkeeping_the_consumer_stamps_still_reaches_the_record(db):
    """``correlation_id`` and ``trigger_hops`` are refused as event INPUTS; the
    consumer writes its own beside them on the run's record, where the
    emit-on-completion step reads them."""
    from unittest.mock import AsyncMock, MagicMock, patch

    from src.services.triggers.queue_consumer_service import (
        TriggerQueueConsumerService,
    )
    from tests.unit.services.catalog.crew_workspaces import routed_to

    module = "src.services.triggers.queue_consumer_service"
    execution = "src.services.execution.service.ExecutionService"
    repo = MagicMock(mark_dispatched=AsyncMock(), mark_failed=AsyncMock())
    record = AsyncMock()
    snap = {
        "id": 12,
        "group_id": A,
        "target": {"kind": "crew", "id": str(A_CREW)},
        "payload": {"inputs": {"topic": "sales"}},
        "correlation_id": "chain-1",
        "hops": 2,
        "attempts": 0,
    }
    with (
        patch(f"{module}.routed_scoped_session", routed_to(db)),
        patch(f"{module}.TriggerQueueRepository", return_value=repo),
        patch(f"{execution}.create_run_record", record),
        patch(f"{execution}.run_crew_execution", AsyncMock()),
        patch(
            "src.services.execution.status.ExecutionStatusService."
            "broadcast_execution_created",
            AsyncMock(),
        ),
        patch(
            "src.utils.databricks_auth.get_auth_context",
            AsyncMock(return_value=None),
        ),
    ):
        await TriggerQueueConsumerService()._dispatch(snap)

    repo.mark_failed.assert_not_awaited()
    stored = record.await_args.kwargs["inputs"]
    assert stored["correlation_id"] == "chain-1"
    assert stored["trigger_hops"] == 2
    assert stored["inputs"] == {"topic": "sales", "process": "sequential"}
