"""The trace handlers: how they match this run's agent, and that they never break a run."""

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
async def test_matches_via_from_agent_when_agent_id_absent():
    """An event with no agent_id but a from_agent whose id matches is captured."""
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
        captured["ToolUsageStartedEvent"](
            object(),
            SimpleNamespace(
                agent_id=None,
                from_agent=SimpleNamespace(id="aid-1"),
                tool_name="T",
                tool_args={"a": 1},
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_awaited_once()
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "tool_usage"


@pytest.mark.asyncio
async def test_matches_via_agent_role_when_ids_absent():
    """An event with no ids but a matching agent_role is captured."""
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
        captured["ToolUsageStartedEvent"](
            object(),
            SimpleNamespace(
                agent_id=None,
                from_agent=None,
                agent_role="Researcher",
                tool_name="T",
                tool_args="raw-args",
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_awaited_once()
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "tool_usage"


@pytest.mark.asyncio
async def test_handlers_swallow_internal_errors():
    """Every trace handler is wrapped so a malformed event can never break the
    run. An event that raises on attribute access is swallowed (logged at debug)
    and no trace is written — the run still completes."""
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

    class _Boom:
        # Any attribute access raises a NON-AttributeError, which getattr(...)
        # propagates — exercising each handler's outer try/except.
        def __getattr__(self, name):
            raise RuntimeError("boom attr")

    def _emit(captured):
        boom = _Boom()
        for handler in captured.values():
            # LiteAgent handlers gate on `source is agent` first, so pass the
            # real agent as source to reach the body; the rest match by event.
            handler(mock_agent, boom)

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    # Every registered handler was exercised, and none wrote a trace or raised.
    for ev in (
        "ToolUsageStartedEvent",
        "ToolUsageFinishedEvent",
        "ToolUsageErrorEvent",
        "LLMCallStartedEvent",
        "LLMCallCompletedEvent",
        "LLMCallFailedEvent",
    ):
        assert ev in captured
    trace_instance.create_trace.assert_not_awaited()


@pytest.mark.asyncio
async def test_llm_started_truncates_large_prompt():
    """A very large request prompt is capped in the llm_call trace."""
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

    big = "y" * 25000

    def _emit(captured):
        captured["LLMCallStartedEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1", model="m", messages=[{"role": "user", "content": big}]
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["output"]["content"].endswith("…[truncated]")


@pytest.mark.asyncio
async def test_llm_started_msgs_str_non_dict_and_uniterable():
    """_msgs_str renders non-dict list items via str(), and falls back to
    str(messages) when the payload isn't iterable."""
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
        # list with a non-dict item → str(item); then an uniterable int → fallback.
        captured["LLMCallStartedEvent"](
            mock_agent,
            SimpleNamespace(agent_id="aid-1", model="m", messages=["plain line", 7]),
        )
        captured["LLMCallStartedEvent"](
            mock_agent, SimpleNamespace(agent_id="aid-1", model="m", messages=12345)
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    calls = [c.args[0] for c in trace_instance.create_trace.await_args_list]
    contents = [c["output"]["content"] for c in calls if c["event_type"] == "llm_call"]
    assert any("plain line" in c and "7" in c for c in contents)
    assert any(c == "12345" for c in contents)


@pytest.mark.asyncio
async def test_schedule_trace_failure_is_swallowed(monkeypatch):
    """If scheduling the persist onto the loop fails, the handler swallows it and
    the run still completes (no trace written)."""
    import asyncio as _asyncio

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
        captured["ToolUsageStartedEvent"](
            mock_agent, SimpleNamespace(agent_id="aid-1", tool_name="T", tool_args={})
        )

    # _schedule_trace uses run_coroutine_threadsafe; force it to raise. The flush
    # block uses wrap_future/gather (not this), so only scheduling is affected.
    monkeypatch.setattr(
        _asyncio,
        "run_coroutine_threadsafe",
        MagicMock(side_effect=RuntimeError("loop closed")),
    )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_not_awaited()


@pytest.mark.asyncio
async def test_new_handlers_ignore_events_for_other_agents():
    """tool-error and the three LLM handlers all drop events that don't belong to
    this run (covers each handler's `if not _matches: return`)."""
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
        other = dict(
            agent_id="zzz",
            from_agent=None,
            agent_role="Nope",
            agent=None,
            tool_name="T",
            tool_args={},
            error="e",
            model="m",
            response="r",
            messages=None,
            usage=None,
        )
        captured["ToolUsageErrorEvent"](object(), SimpleNamespace(**other))
        captured["LLMCallStartedEvent"](object(), SimpleNamespace(**other))
        captured["LLMCallCompletedEvent"](object(), SimpleNamespace(**other))
        captured["LLMCallFailedEvent"](object(), SimpleNamespace(**other))

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_not_awaited()


@pytest.mark.asyncio
async def test_matches_via_agent_identity():
    """An event carrying the agent INSTANCE (no agent_id) matches by identity."""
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
        captured["ToolUsageStartedEvent"](
            object(),
            SimpleNamespace(
                agent_id=None,
                from_agent=None,
                agent_role=None,
                agent=mock_agent,
                tool_name="T",
                tool_args={"a": 1},
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_awaited_once()
    assert trace_instance.create_trace.await_args.args[0]["event_type"] == "tool_usage"


@pytest.mark.asyncio
async def test_llm_completed_unserializable_usage_is_tolerated():
    """If token-usage can't be JSON-serialized it's dropped, not fatal — the
    llm_response trace is still written with the content."""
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

    circular: dict = {}
    circular["self"] = circular  # json.dumps raises ValueError (circular ref)

    def _emit(captured):
        captured["LLMCallCompletedEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1", model="m", response="hello", usage=circular
            ),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "llm_response"
    assert td["output"]["content"] == "hello"
    assert "usage" not in td["output"]["extra_data"]
