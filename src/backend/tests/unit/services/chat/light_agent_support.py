"""Shared helpers for the light-agent runner tests (chat path).

Split out of test_execution_runner_light_agent.py to keep that module under its
size ratchet. The names are re-exported there, so importers are unchanged.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import src.core.events as _ce
from src.schemas.execution import CrewConfig
from src.services.chat.service import run_light_agent
from src.utils.user_context import GroupContext

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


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


def _fake_session():
    """An async-context-manager DB session whose commit() is awaitable."""
    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=None)
    return session


async def _run_with_captured_handlers(
    exec_id, config, ctx, mock_agent, trace_instance, emit_during_kickoff
):
    """Run run_light_agent with the bus register_handler/off patched to capture
    handlers, invoking ``emit_during_kickoff(captured)`` while kickoff runs."""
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
        patch("src.db.session.routed_scoped_session", return_value=_fake_session()),
        patch(
            "src.db.session.get_isolated_db_session",
            side_effect=lambda: _fake_session(),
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
        result = await run_light_agent(exec_id, config, group_context=ctx)
    return result, captured
