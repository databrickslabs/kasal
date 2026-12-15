"""``ExecutionService`` does not send an exception's text to the client.

An unexpected failure while a run is created or started (a database error, a
model that cannot be resolved) is logged with its trace, and the client gets a
fixed message carrying the id to quote. A message written FOR the client (a
``BadRequestError``, a ``NotFoundError``) passes through as it is.
"""

import logging
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import BadRequestError, KasalError, NotFoundError
from src.schemas.execution import CrewConfig
from src.services.execution.service import ExecutionService
from src.utils.user_context import GroupContext

FREEZE = "src.services.execution.config.run_freeze.freeze"
LEAK = "connection to db-host.internal failed: password=hunter2"
RUN_ID = "11111111-2222-4333-8444-555555555555"


def _config() -> CrewConfig:
    return CrewConfig(
        agents_yaml={"analyst": {"role": "Analyst"}},
        tasks_yaml={"report": {"description": "Report", "agent": "analyst"}},
        inputs={},
        execution_type="crew",
    )


def _context() -> GroupContext:
    return GroupContext(group_ids=["g1"], group_email="u@example.com")


async def _create(failure: Exception) -> KasalError:
    service = ExecutionService(session=MagicMock())
    with (
        patch(FREEZE, new=AsyncMock(side_effect=failure)),
        patch.object(ExecutionService, "create_execution_id", return_value=RUN_ID),
        pytest.raises(KasalError) as raised,
    ):
        await service.create_execution(config=_config(), group_context=_context())
    return raised.value


@pytest.mark.asyncio
async def test_an_unexpected_failure_is_answered_with_the_run_id_only(caplog):
    with caplog.at_level(logging.ERROR):
        error = await _create(RuntimeError(LEAK))

    assert error.status_code == 500
    assert error.detail == (f"Failed to create execution {RUN_ID}; see the server log.")
    assert "hunter2" not in error.detail and "db-host" not in error.detail
    # The cause is not lost: it is chained, and logged with its trace.
    assert isinstance(error.__cause__, RuntimeError)
    logged = [r for r in caplog.records if RUN_ID in r.getMessage() and r.exc_info]
    assert logged and LEAK in str(logged[0].exc_info[1])


@pytest.mark.asyncio
async def test_an_internal_value_error_is_not_passed_on_either():
    error = await _create(ValueError(LEAK))

    assert type(error) is KasalError and LEAK not in error.detail


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    [BadRequestError("Model 'x' is not enabled"), NotFoundError("Flow not found")],
)
async def test_a_message_written_for_the_client_passes_through(refusal):
    assert await _create(refusal) is refusal


@pytest.mark.asyncio
async def test_starting_a_flow_answers_with_the_job_id_only():
    service = ExecutionService(session=MagicMock())
    service.kasal_execution_service = MagicMock(
        run_flow_execution=AsyncMock(side_effect=RuntimeError(LEAK))
    )

    with pytest.raises(KasalError) as raised:
        await service.execute_flow(flow_id=uuid.uuid4(), job_id="job-7")

    assert raised.value.detail == "Unexpected error in execute_flow (job job-7)"
    assert isinstance(raised.value.__cause__, RuntimeError)


@pytest.mark.asyncio
async def test_listing_a_flows_runs_answers_with_a_fixed_message():
    service = ExecutionService(session=MagicMock())
    service.kasal_execution_service = MagicMock(
        get_flow_executions_by_flow=AsyncMock(side_effect=RuntimeError(LEAK))
    )

    with pytest.raises(KasalError) as raised:
        await service.get_executions_by_flow(uuid.uuid4())

    assert raised.value.detail == "Error getting executions"
