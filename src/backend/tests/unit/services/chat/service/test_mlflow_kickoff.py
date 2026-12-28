"""The light agent's MLflow root trace and its chat session tag."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.services.chat.service import LightAgentService

from .support import make_group_context, patch_mlflow_uc_stack


@pytest.mark.asyncio
async def test_kickoff_plain_when_mlflow_tracing_not_ready():
    """MLflow setup reports tracing not ready → kickoff runs plainly, no session."""
    svc = LightAgentService()
    agent = AsyncMock()
    agent.kickoff_async = AsyncMock(return_value=SimpleNamespace(raw="hi"))
    config = SimpleNamespace(model="m", inputs={}, session_id="sess-1")

    update_mock = MagicMock()
    with patch_mlflow_uc_stack(False, update_mock):
        out = await svc._kickoff_with_mlflow_trace(
            agent, "the prompt", config, "exec-1", "ctx", None, "g1"
        )

    assert out.raw == "hi"
    agent.kickoff_async.assert_awaited_once_with("the prompt")
    update_mock.assert_not_called()


@pytest.mark.asyncio
async def test_kickoff_traces_and_tags_session():
    """Tracing ready → runs the parent MLflow setup for the group and tags the
    chat session id + user; kickoff runs exactly once."""
    svc = LightAgentService()
    agent = AsyncMock()
    agent.kickoff_async = AsyncMock(return_value=SimpleNamespace(raw="hello"))
    ctx = make_group_context(["g1"])
    ctx.group_email = "user@example.com"
    config = SimpleNamespace(
        model="m", inputs={"run_name": "My Run"}, session_id="sess-42"
    )

    update_mock = MagicMock()
    with patch_mlflow_uc_stack(True, update_mock) as configure_mock:
        out = await svc._kickoff_with_mlflow_trace(
            agent, "the prompt", config, "exec-1", "ctx", ctx, "g1"
        )

    assert out.raw == "hello"
    agent.kickoff_async.assert_awaited_once()
    configure_mock.assert_awaited_once()
    assert configure_mock.await_args.args[1] is ctx
    assert configure_mock.await_args.kwargs.get("label") == "Chat"
    # Chat-only session/user metadata.
    update_mock.assert_called_once()
    md = update_mock.call_args.kwargs.get("metadata")
    assert md["mlflow.trace.session"] == "sess-42"
    assert md["mlflow.trace.user"] == "user@example.com"


@pytest.mark.asyncio
async def test_kickoff_session_id_from_inputs_fallback():
    """session_id may ride in config.inputs (not top-level) — it's still tagged."""
    svc = LightAgentService()
    agent = AsyncMock()
    agent.kickoff_async = AsyncMock(return_value=SimpleNamespace(raw="hello"))
    config = SimpleNamespace(
        model="m", inputs={"session_id": "sess-in-inputs"}, session_id=None
    )

    update_mock = MagicMock()
    with patch_mlflow_uc_stack(True, update_mock):
        out = await svc._kickoff_with_mlflow_trace(
            agent, "the prompt", config, "exec-1", "ctx", None, "g1"
        )

    assert out.raw == "hello"
    update_mock.assert_called_once()
    assert (
        update_mock.call_args.kwargs.get("metadata")["mlflow.trace.session"]
        == "sess-in-inputs"
    )


@pytest.mark.asyncio
async def test_kickoff_no_session_tag_without_session_id():
    """No session_id anywhere → still traced, but NO session metadata is set."""
    svc = LightAgentService()
    agent = AsyncMock()
    agent.kickoff_async = AsyncMock(return_value=SimpleNamespace(raw="x"))
    config = SimpleNamespace(model="m", inputs={}, session_id=None)

    update_mock = MagicMock()
    with patch_mlflow_uc_stack(True, update_mock) as configure_mock:
        out = await svc._kickoff_with_mlflow_trace(
            agent, "the prompt", config, "exec-1", "ctx", None, "g1"
        )

    assert out.raw == "x"
    agent.kickoff_async.assert_awaited_once()
    configure_mock.assert_awaited_once()  # still traced
    update_mock.assert_not_called()  # but no session tag
