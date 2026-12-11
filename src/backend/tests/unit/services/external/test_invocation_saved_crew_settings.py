"""A crew published over MCP / A2A runs with the settings saved on the crew.

``start_run`` builds the run through ``catalog.crew_run_config``, the projection
every launcher of a saved crew shares. So a hierarchical crew with a manager
model and reasoning on runs that way for an external caller; reasoning off
sends no reasoning config (it used to be sent always, and the caller could
replace it); and a crew that lost a row, or arguments naming an engine setting,
are refused with a ``BadRequestError`` before any run exists. That is a 400 on
the REST and A2A surfaces and a client error over MCP JSON-RPC.

Real catalog services over a real SQLite database; only the run start is mocked.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from src.core.exceptions import BadRequestError
from src.services.catalog.crew_run_config import ENGINE_INPUT_KEYS
from src.services.external.identity import ExternalCaller
from src.services.external.invocation import start_run
from tests.unit.services.catalog.crew_workspaces import (
    A_CREW,
    A_WRITE,
    CALLER_A,
    HIERARCHICAL_WITH_REASONING,
    HIERARCHICAL_WITH_REASONING_INPUTS,
    delete_task,
    save_on_crew,
    seeded_database,
)

ORIGIN = {"external_origin": "mcp:a@example.com"}


@pytest_asyncio.fixture
async def db():
    async with seeded_database() as maker:
        yield maker


async def _start(maker, inputs=None):
    """Start the published crew; returns the mocked ``ExecutionService``."""
    service = MagicMock()
    service.create_execution = AsyncMock(
        return_value={"execution_id": "run-1", "status": "pending"}
    )
    caller = ExternalCaller(
        group_context=CALLER_A, protocol="mcp", identifier="a@example.com"
    )
    publication = SimpleNamespace(
        entity_type="crew",
        entity_id=str(A_CREW),
        external_name="research",
        group_id=CALLER_A.primary_group_id,
    )
    with patch("src.services.execution.service.ExecutionService", return_value=service):
        async with maker() as session:
            try:
                await start_run(caller, publication, inputs=inputs, session=session)
            except BadRequestError as refused:
                service.refused = refused
            else:
                service.refused = None
    return service


def _config(service):
    assert service.refused is None
    return service.create_execution.await_args.kwargs["config"]


@pytest.mark.asyncio
async def test_a_hierarchical_crew_with_reasoning_runs_that_way(db):
    await save_on_crew(db, **HIERARCHICAL_WITH_REASONING)

    config = _config(await _start(db, inputs={"request": "the ask"}))

    assert config.inputs == {
        "request": "the ask",
        **HIERARCHICAL_WITH_REASONING_INPUTS,
        **ORIGIN,
    }
    assert config.reasoning is True
    # Linked to its crew, like every other run of a saved crew.
    assert config.crew_id == str(A_CREW)


@pytest.mark.asyncio
async def test_reasoning_off_sends_no_reasoning_config(db):
    await save_on_crew(db, **{**HIERARCHICAL_WITH_REASONING, "reasoning": False})

    config = _config(await _start(db))

    assert config.reasoning is False
    assert config.inputs == {
        "process": "hierarchical",
        "manager_llm": "manager-model",
        **ORIGIN,
    }


@pytest.mark.asyncio
async def test_a_crew_with_no_settings_saved_runs_sequential(db):
    assert _config(await _start(db)).inputs == {"process": "sequential", **ORIGIN}


@pytest.mark.asyncio
async def test_a_crew_that_lost_a_task_is_refused_before_any_run(db):
    await delete_task(db, A_WRITE)

    service = await _start(db)

    service.create_execution.assert_not_awaited()
    assert f"task {A_WRITE} no longer exists" in service.refused.detail
    assert service.refused.status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize("key", sorted(ENGINE_INPUT_KEYS))
async def test_an_argument_naming_an_engine_setting_is_refused(db, key):
    await save_on_crew(db, **HIERARCHICAL_WITH_REASONING)

    service = await _start(db, inputs={"request": "the ask", key: "x"})

    service.create_execution.assert_not_awaited()
    assert key in service.refused.detail
    assert service.refused.status_code == 400


@pytest.mark.asyncio
async def test_the_callers_origin_is_the_servers_not_the_callers(db):
    config = _config(await _start(db, inputs={"external_origin": "a2a:someone"}))

    assert config.inputs["external_origin"] == ORIGIN["external_origin"]
