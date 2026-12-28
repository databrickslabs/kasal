"""Tool activity on the event bus becomes tool_run / tool_error traces for this run's agent only."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.chat.service import run_light_agent

from .support import (
    LightRun,
    make_config,
    make_group_context,
    run_with_captured_handlers,
)


@pytest.mark.asyncio
async def test_tool_finished_event_emits_tool_run_trace():
    """A ToolUsageFinishedEvent for THIS agent emits a ``<tool>_run`` trace (the
    tool_result the chat pane renders) carrying tool name, input and output."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Researcher",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={
            "task_t1": {"id": "task_t1", "description": "Find the top customers"}
        },
    )
    ctx = make_group_context(["g1"])

    mock_agent = AsyncMock()
    mock_agent.id = "aid-1"  # the runner scopes handlers by str(agent.id)

    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        handler = captured["ToolUsageFinishedEvent"]
        handler(
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1",
                tool_name="Serper Search",
                tool_args={"q": "top customers"},
                output="1. Acme  2. Globex",
                started_at=None,
                finished_at=None,
            ),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "ToolUsageStartedEvent" in captured and "ToolUsageFinishedEvent" in captured
    trace_instance.create_trace.assert_awaited_once()
    trace_data = trace_instance.create_trace.await_args.args[0]
    assert trace_data["job_id"] == exec_id
    assert trace_data["event_type"].endswith("_run")
    assert trace_data["event_source"] == "Researcher"
    out = trace_data["output"]
    assert out["tool_name"] == "Serper Search"
    assert "top customers" in out["input"]
    assert "Acme" in out["content"]
    assert trace_data.get("group_id") == "g1"  # tenant isolation carried


@pytest.mark.asyncio
async def test_tool_event_for_other_agent_is_ignored():
    """A tool event whose agent_id doesn't match this run is dropped — no
    cross-talk between concurrent in-process light runs (tenant-safe)."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Assistant",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "hi"}},
    )
    ctx = make_group_context(["g1"])

    mock_agent = AsyncMock()
    mock_agent.id = "aid-1"

    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        # Event belongs to a DIFFERENT agent → must be ignored.
        captured["ToolUsageFinishedEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="other-agent",
                tool_name="X",
                tool_args="a",
                output="r",
                started_at=None,
                finished_at=None,
                agent=object(),
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_not_awaited()


@pytest.mark.asyncio
async def test_tool_trace_backend_failure_never_breaks_run():
    """If the trace backend raises, the tool handler swallows it and the run
    still completes."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Assistant",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "hi"}},
    )
    ctx = make_group_context(["g1"])

    mock_agent = AsyncMock()
    mock_agent.id = "aid-1"

    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock(side_effect=RuntimeError("db down"))

    def _emit(captured):
        captured["ToolUsageFinishedEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1",
                tool_name="X",
                tool_args="a",
                output="r",
                started_at=None,
                finished_at=None,
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_awaited_once()  # attempted, error swallowed


@pytest.mark.asyncio
async def test_tool_error_event_emits_tool_error_trace():
    """A ToolUsageErrorEvent for THIS agent emits a ``<tool>_error`` trace
    carrying the error text, so a failed/timed-out tool call is visible."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Researcher",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "find"}},
    )
    ctx = make_group_context(["g1"])
    mock_agent = AsyncMock()
    mock_agent.id = "aid-1"
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        captured["ToolUsageErrorEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1",
                tool_name="Genie Search",
                tool_args={"q": "x"},
                error="HTTP 403 Forbidden",
            ),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "ToolUsageErrorEvent" in captured
    trace_instance.create_trace.assert_awaited_once()
    td = trace_instance.create_trace.await_args.args[0]
    assert td["job_id"] == exec_id
    assert td["event_type"] == "geniesearch_error"
    assert td["output"]["error"] == "HTTP 403 Forbidden"
    assert "403" in td["output"]["content"]
    assert td.get("group_id") == "g1"


@pytest.mark.asyncio
async def test_tool_error_event_for_other_agent_is_ignored():
    """A tool error whose agent_id doesn't match this run is dropped."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Researcher",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "find"}},
    )
    ctx = make_group_context(["g1"])
    mock_agent = AsyncMock()
    mock_agent.id = "aid-1"
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        captured["ToolUsageErrorEvent"](
            object(),
            SimpleNamespace(
                agent_id="other",
                from_agent=None,
                agent_role="Other",
                tool_name="T",
                error="boom",
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_not_awaited()
