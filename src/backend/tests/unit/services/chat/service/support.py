"""Builders and the captured-handler runner shared by the light-agent (chat path) suites."""

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import src.core.events as _ce
from src.models.execution_status import ExecutionStatus
from src.schemas.execution import CrewConfig
from src.utils.user_context import GroupContext


def make_config(**kwargs):
    config_kwargs = {
        "model": kwargs.get("model", "gpt-4"),
        "inputs": kwargs.get("inputs", {}),
        "planning": kwargs.get("planning", False),
    }
    if kwargs.get("agents_yaml") is not None:
        config_kwargs["agents_yaml"] = kwargs["agents_yaml"]
    if kwargs.get("tasks_yaml") is not None:
        config_kwargs["tasks_yaml"] = kwargs["tasks_yaml"]
    return CrewConfig(**config_kwargs)


def make_group_context(group_ids=None):
    ctx = MagicMock(spec=GroupContext)
    ctx.group_ids = group_ids or ["g1"]
    ctx.primary_group_id = (group_ids or ["g1"])[0]
    ctx.group_email = "tenant@example.com"
    ctx.access_token = None
    return ctx


def fake_session():
    """An async-context-manager DB session whose commit() is awaitable."""
    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=None)
    return session


@dataclass(frozen=True)
class LightRun:
    """One light-agent run under test: its id, config, tenant, agent and trace."""

    exec_id: str
    config: CrewConfig
    ctx: object
    agent: MagicMock
    trace: object


async def run_with_captured_handlers(runner, run, emit_during_kickoff):
    """Run ``runner`` (run_light_agent) with the bus register_handler/off patched
    to capture handlers, invoking ``emit_during_kickoff(captured)`` while kickoff
    runs."""
    exec_id, config, ctx = run.exec_id, run.config, run.ctx
    mock_agent, trace_instance = run.agent, run.trace
    captured = {}

    def _cap(event_type, handler):
        captured[event_type.__name__] = handler

    async def _kickoff(prompt):
        emit_during_kickoff(captured)
        await asyncio.sleep(
            0.05
        )  # let scheduled (run_coroutine_threadsafe) persists run
        return SimpleNamespace(raw="done")

    mock_agent.kickoff_async = AsyncMock(side_effect=_kickoff)

    trace_cls = MagicMock(return_value=trace_instance)
    update_mock = AsyncMock(return_value=True)
    with (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch(
            "src.db.session.get_isolated_db_session",
            side_effect=lambda: fake_session(),
        ),
        patch("src.utils.user_context.UserContext"),
        patch("src.services.settings.api_keys.ApiKeysService"),
        patch(
            "src.services.tools.tool_factory.ToolFactory.create",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ),
        patch(
            "src.services.execution.kernel.agent_tools.build_agent_with_tools",
            new_callable=AsyncMock,
            return_value=mock_agent,
        ),
        patch("src.services.trace.ExecutionTraceService", trace_cls),
        # Memory is only attached when an embedder exists. The default Databricks
        # embedder needs a sign-in these tests do not have, so the run is given an
        # explicitly configured one. Nothing is embedded: the save hook is driven
        # directly, and the provider builds its config without a network call.
        patch(
            "src.services.execution.config.embedder_config_builder."
            "EmbedderConfigBuilder.get_embedder_config_from_agents",
            return_value={
                "provider": "ollama",
                "config": {"model": "nomic-embed-text"},
            },
        ),
        patch.object(_ce.event_bus, "register_handler", side_effect=_cap),
        patch.object(_ce.event_bus, "off"),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            update_mock,
        ),
    ):
        result = await runner(exec_id, config, group_context=ctx)
    return result, captured


def light_patches(mock_agent, update_mock, compose_mock):
    """The standard happy-path patch stack + a patched A2UI composer."""
    return (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch("src.utils.user_context.UserContext"),
        patch("src.services.settings.api_keys.ApiKeysService"),
        patch(
            "src.services.tools.tool_factory.ToolFactory.create",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ),
        patch(
            "src.services.execution.kernel.agent_tools.build_agent_with_tools",
            new_callable=AsyncMock,
            return_value=mock_agent,
        ),
        patch("src.services.a2ui.runner.compose_surface", compose_mock),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            update_mock,
        ),
    )


def a2ui_config_and_agent(answer="Hello there!"):
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Assistant",
                "goal": "g",
                "backstory": "b",
                "tools": [],
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={
            "task_t1": {
                "id": "task_t1",
                # A deck prompt would be HTML-owned (compose skipped) — use a
                # dashboard ask so the A2UI envelope path is what's exercised.
                "description": "Make a KPI dashboard",
                "expected_output": "a dashboard",
            }
        },
    )
    mock_agent = AsyncMock()
    mock_agent.kickoff_async = AsyncMock(return_value=SimpleNamespace(raw=answer))
    return config, mock_agent


async def completed_result(update_mock):
    completed = [
        c
        for c in update_mock.call_args_list
        if c.kwargs.get("status") == ExecutionStatus.COMPLETED.value
    ]
    assert completed, "expected a COMPLETED status write"
    return completed[-1].kwargs.get("result")


@contextmanager
def patch_mlflow_uc_stack(tracing_ready, update_mock):
    """Patch the light-agent MLflow stack: the parent-process setup returning
    ``tracing_ready`` (and owning the process binding), the root-trace context
    manager, the trace-attribute helpers, and the session-tag API. Yields the
    configure mock for assertions."""
    import mlflow

    @contextmanager
    def _fake_trace(name, inputs=None):
        yield MagicMock()

    configure_mock = AsyncMock(return_value=tracing_ready)

    with (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch(
            "src.services.mlflow.mlflow_parent_setup.configure_parent_mlflow_tracing",
            configure_mock,
        ),
        patch(
            "src.services.mlflow.mlflow_parent_setup.owns_process_binding",
            return_value=True,
        ),
        patch("src.services.mlflow.tracing.start_root_trace", _fake_trace),
        patch("src.services.mlflow.mlflow_setup.set_trace_attributes"),
        patch(
            "src.services.mlflow.mlflow_setup.extract_trace_outputs",
            return_value=None,
        ),
        patch.object(mlflow, "update_current_trace", update_mock),
    ):
        yield configure_mock
