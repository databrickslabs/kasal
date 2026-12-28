"""Agent and LLM events on the bus become response and llm_call traces."""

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
async def test_agent_completed_event_emits_response_run_trace():
    """A LiteAgentExecutionCompletedEvent for THIS agent (source is agent) emits a
    ``response_run`` trace so a tool-less chat answer still shows a step. Chat mode
    does NOT reason/plan, so the step is the agent's answer generation."""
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
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "Say hi"}},
    )
    ctx = make_group_context(["g1"])

    mock_agent = AsyncMock()
    mock_agent.id = "aid-1"

    trace_instance = MagicMock()
    trace_instance.create_trace = AsyncMock()

    def _emit(captured):
        # Started records the kickoff time (for duration); completed emits the trace.
        captured["LiteAgentExecutionStartedEvent"](mock_agent, SimpleNamespace())
        captured["LiteAgentExecutionCompletedEvent"](
            mock_agent, SimpleNamespace(output="Hi there, how can I help?")
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "LiteAgentExecutionCompletedEvent" in captured
    trace_instance.create_trace.assert_awaited_once()
    trace_data = trace_instance.create_trace.await_args.args[0]
    assert trace_data["job_id"] == exec_id
    assert trace_data["event_type"] == "response_run"
    assert trace_data["event_source"] == "Assistant"
    out = trace_data["output"]
    assert out["tool_name"] == "Response"
    assert "how can I help" in out["content"]
    assert trace_data.get("group_id") == "g1"  # tenant isolation carried


@pytest.mark.asyncio
async def test_agent_event_for_other_agent_is_ignored():
    """A LiteAgent event whose source is NOT this run's agent is dropped — no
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
        # source is a DIFFERENT agent instance → must be ignored.
        captured["LiteAgentExecutionCompletedEvent"](
            object(), SimpleNamespace(output="leak")
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    trace_instance.create_trace.assert_not_awaited()


@pytest.mark.asyncio
async def test_llm_started_event_emits_llm_call_trace_with_prompt():
    """LLMCallStartedEvent → ``llm_call`` trace whose content/extra_data carry the
    request prompt (so the timeline's 'LLM Request → View' shows the request)."""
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
        captured["LLMCallStartedEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1",
                model="databricks-llama-4-maverick",
                messages=[
                    {"role": "system", "content": "You are helpful"},
                    {"role": "user", "content": "find the top customers"},
                ],
            ),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "LLMCallStartedEvent" in captured
    trace_instance.create_trace.assert_awaited_once()
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "llm_call"
    assert "top customers" in td["output"]["content"]
    assert td["output"]["extra_data"]["model"] == "databricks-llama-4-maverick"
    assert td["output"]["extra_data"]["prompt_length"] > 0


@pytest.mark.asyncio
async def test_llm_started_event_with_string_messages():
    """_msgs_str handles a plain-string messages payload."""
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
        captured["LLMCallStartedEvent"](
            mock_agent,
            SimpleNamespace(agent_id="aid-1", model="m", messages="raw prompt string"),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["output"]["content"] == "raw prompt string"


@pytest.mark.asyncio
async def test_llm_started_event_with_no_messages():
    """_msgs_str returns empty when there are no messages (no crash)."""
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
        captured["LLMCallStartedEvent"](
            mock_agent, SimpleNamespace(agent_id="aid-1", model="m", messages=None)
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["output"]["content"] == ""


@pytest.mark.asyncio
async def test_llm_completed_event_emits_llm_response_trace():
    """LLMCallCompletedEvent → ``llm_response`` trace with the response text and
    output_length stamped in trace_metadata (what the timeline label reads)."""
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
        captured["LLMCallCompletedEvent"](
            mock_agent,
            SimpleNamespace(
                agent_id="aid-1",
                model="databricks-llama",
                response="The answer is 42",
                usage={"total_tokens": 10},
            ),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "LLMCallCompletedEvent" in captured
    trace_instance.create_trace.assert_awaited_once()
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "llm_response"
    assert td["output"]["content"] == "The answer is 42"
    assert td["output"]["extra_data"]["output_length"] == len("The answer is 42")
    assert td["output"]["extra_data"]["usage"] == {"total_tokens": 10}
    assert td["trace_metadata"]["output_length"] == len("The answer is 42")
    assert td["trace_metadata"]["model"] == "databricks-llama"


@pytest.mark.asyncio
async def test_llm_completed_event_truncates_large_response():
    """A very large LLM response is capped so a trace row can't bloat the run."""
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

    big = "x" * 25000

    def _emit(captured):
        captured["LLMCallCompletedEvent"](
            mock_agent,
            SimpleNamespace(agent_id="aid-1", model="m", response=big, usage=None),
        )

    result, _ = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    td = trace_instance.create_trace.await_args.args[0]
    assert td["output"]["content"].endswith("…[truncated]")
    assert len(td["output"]["content"]) < len(big)
    # usage absent → no usage key
    assert "usage" not in td["output"]["extra_data"]


@pytest.mark.asyncio
async def test_llm_failed_event_emits_llm_call_failed_trace():
    """LLMCallFailedEvent → ``llm_call_failed`` trace carrying the error."""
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
        captured["LLMCallFailedEvent"](
            mock_agent,
            SimpleNamespace(agent_id="aid-1", model="m", error="rate limited"),
        )

    result, captured = await run_with_captured_handlers(
        run_light_agent,
        LightRun(exec_id, config, ctx, mock_agent, trace_instance),
        _emit,
    )

    assert result["status"] == ExecutionStatus.COMPLETED.value
    assert "LLMCallFailedEvent" in captured
    trace_instance.create_trace.assert_awaited_once()
    td = trace_instance.create_trace.await_args.args[0]
    assert td["event_type"] == "llm_call_failed"
    assert td["output"]["error"] == "rate limited"
