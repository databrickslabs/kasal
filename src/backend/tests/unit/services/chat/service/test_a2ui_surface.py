"""run_light_agent wraps its answer in an A2UI surface, and never fails the run over one."""

import asyncio
import uuid
from unittest.mock import AsyncMock

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.chat.service import run_light_agent

from .support import (
    a2ui_config_and_agent,
    completed_result,
    light_patches,
    make_group_context,
)


@pytest.mark.asyncio
async def test_a2ui_surface_wraps_result_in_envelope():
    """When the composer returns a surface, the persisted result is the
    ``{"text", "a2ui"}`` envelope (not the bare string), carrying both the
    prose answer and the rich surface for the chat to render."""
    exec_id = f"light-{uuid.uuid4()}"
    config, mock_agent = a2ui_config_and_agent("Hello there!")
    ctx = make_group_context(["g1"])

    surface = {
        "surfaceKind": "dashboard",
        "root": "root",
        "components": [{"id": "root", "component": "Grid", "children": []}],
    }
    compose_mock = AsyncMock(return_value=surface)
    update_mock = AsyncMock(return_value=True)

    p = light_patches(mock_agent, update_mock, compose_mock)
    with p[0], p[1], p[2], p[3], p[4], p[5], p[6]:
        result = await run_light_agent(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.COMPLETED.value
    compose_mock.assert_awaited_once()
    # Composed against the agent's prose answer (first positional arg).
    assert compose_mock.await_args.args[0] == "Hello there!"
    assert await completed_result(update_mock) == {
        "text": "Hello there!",
        "a2ui": surface,
    }


@pytest.mark.asyncio
async def test_a2ui_none_keeps_plain_answer():
    """When the composer returns None ("nothing to render" / A2UI disabled), the
    result stays the bare prose string — today's conversational behavior."""
    exec_id = f"light-{uuid.uuid4()}"
    config, mock_agent = a2ui_config_and_agent("Just a chat reply.")
    ctx = make_group_context(["g1"])

    compose_mock = AsyncMock(return_value=None)
    update_mock = AsyncMock(return_value=True)

    p = light_patches(mock_agent, update_mock, compose_mock)
    with p[0], p[1], p[2], p[3], p[4], p[5], p[6]:
        result = await run_light_agent(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert await completed_result(update_mock) == "Just a chat reply."


@pytest.mark.asyncio
async def test_a2ui_timeout_keeps_plain_answer():
    """A slow/hung composer (TimeoutError out of the bounded wait_for) must NOT
    block the terminal status — the run completes with the plain answer."""
    exec_id = f"light-{uuid.uuid4()}"
    config, mock_agent = a2ui_config_and_agent("Answer despite slow UI.")
    ctx = make_group_context(["g1"])

    compose_mock = AsyncMock(side_effect=asyncio.TimeoutError())
    update_mock = AsyncMock(return_value=True)

    p = light_patches(mock_agent, update_mock, compose_mock)
    with p[0], p[1], p[2], p[3], p[4], p[5], p[6]:
        result = await run_light_agent(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert await completed_result(update_mock) == "Answer despite slow UI."


@pytest.mark.asyncio
async def test_a2ui_compose_error_never_breaks_run():
    """Any composer exception is swallowed — the run still completes with the
    plain answer rather than failing on an auxiliary UI call."""
    exec_id = f"light-{uuid.uuid4()}"
    config, mock_agent = a2ui_config_and_agent("Answer despite UI error.")
    ctx = make_group_context(["g1"])

    compose_mock = AsyncMock(side_effect=RuntimeError("compose blew up"))
    update_mock = AsyncMock(return_value=True)

    p = light_patches(mock_agent, update_mock, compose_mock)
    with p[0], p[1], p[2], p[3], p[4], p[5], p[6]:
        result = await run_light_agent(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert await completed_result(update_mock) == "Answer despite UI error."
