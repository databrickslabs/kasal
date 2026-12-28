"""Memory retrieval and save events become memory traces for this run's memory only."""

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
async def test_memory_query_emits_memory_retrieval_trace():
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
    mock_agent.memory = object()  # the Memory instance the run scopes by
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        # Three results carry ids, two don't (legacy rows) — the structured
        # record_ids list keeps exactly the ids, capped content or not.
        results = [
            SimpleNamespace(id="00000000-0000-0000-0000-00000000000%d" % i)
            for i in range(1, 4)
        ] + [1, 2]
        captured["MemoryQueryCompletedEvent"](
            mock_agent.memory,
            SimpleNamespace(
                query="swiss news",
                results=results,
                query_time_ms=12748.6,
                stage="selected",  # what reached the prompt — the recalled row
            ),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "MemoryQueryCompletedEvent" in captured
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "memory_retrieval"
    assert td["trace_metadata"]["results_count"] == 5
    assert td["trace_metadata"]["query_time_ms"] == 12748.6
    assert td["output"]["extra_data"]["results_count"] == 5
    # The memory pane reconstructs "what this run recalled" from THESE, never
    # from the capped prose (which truncates away the tail results' ids).
    assert td["trace_metadata"]["record_ids"] == [
        "00000000-0000-0000-0000-000000000001",
        "00000000-0000-0000-0000-000000000002",
        "00000000-0000-0000-0000-000000000003",
    ]


@pytest.mark.asyncio
async def test_memory_retrieval_completed_emits_context_trace():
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
    mock_agent.memory = object()
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        captured["MemoryRetrievalCompletedEvent"](
            mock_agent.memory,
            SimpleNamespace(
                memory_content="User is based in Zurich.", retrieval_time_ms=8626.4
            ),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "memory_retrieval_completed"
    assert "Zurich" in td["output"]["content"]
    assert td["trace_metadata"]["retrieval_time_ms"] == 8626.4


@pytest.mark.asyncio
async def test_memory_retrieval_completed_empty_shows_placeholder():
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
    mock_agent.memory = object()
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        captured["MemoryRetrievalCompletedEvent"](
            mock_agent.memory,
            SimpleNamespace(memory_content=None, retrieval_time_ms=10.0),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["output"]["content"] == "(no memories matched the query)"


@pytest.mark.asyncio
async def test_memory_save_emits_memory_write_trace():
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
    mock_agent.memory = object()
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        # The write trace comes from the SAVE HOOK on the run's Memory (bus
        # handlers are gone before the async persist lands), registered via
        # add_save_hook on the attached memory — the agent's own instance.
        hook = mock_agent.memory.save_hooks[-1]
        hook(
            [
                SimpleNamespace(
                    content="Remember the user likes Switzerland.",
                    id="11111111-2222-3333-4444-555555555555",
                    metadata={},
                )
            ]
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "memory_write"
    assert "Switzerland" in td["output"]["content"]
    # The saved record's id — how the memory pane resolves "what this run
    # wrote" exactly, instead of guessing by completed_at time windows.
    assert td["trace_metadata"]["record_id"] == "11111111-2222-3333-4444-555555555555"


@pytest.mark.asyncio
async def test_memory_events_for_other_run_memory_are_ignored():
    """A memory event whose source is a DIFFERENT Memory instance is dropped — no
    cross-talk between concurrent in-process light runs. Save tracing is
    instance-bound by construction now (a hook ON this run's Memory), so the
    cross-talk check drives the remaining bus-scoped handler (query)."""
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
    mock_agent.memory = object()
    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        captured["MemoryQueryCompletedEvent"](
            object(),
            SimpleNamespace(query="leak", results=[1, 2], query_time_ms=1.0),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_not_awaited()
