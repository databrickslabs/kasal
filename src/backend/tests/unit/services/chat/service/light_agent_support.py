"""Chat turns, memory patches, history patches and trace-writer fakes for the LightAgentService suites."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.chat.run_handlers import RunIdentity
from src.services.chat.service import LightAgentService
from src.services.chat.turn_setup import ChatTurn


def chat_turn(agent_spec, config, log, *, group_id="g1", prompt="hi"):
    """The chat turn ``_attach_memory`` reads: spec, config, workspace, prompt, log."""
    return ChatTurn(
        execution_id="exec-1",
        config=config,
        group_context=None,
        log=log,
        agent_spec=agent_spec,
        prompt=prompt,
        group_id=group_id,
        slide_edit=False,
        role=str(agent_spec.get("role") or "Assistant"),
        trace_context=prompt,
        turn_key="k",
        group_email=None,
        conversation_preamble="",
    )


def chat_config(session_id="sess-1", workspace_scope=True, model="m"):
    return SimpleNamespace(
        session_id=session_id,
        memory_workspace_scope=workspace_scope,
        model=model,
    )


def memory_patches(*, disabled_config=False, sets_memory=True):
    """Patch the CrewMemoryService building blocks the light path composes.

    ``configure_crew_memory_components`` is given a side effect that mirrors the
    real one: it puts the built Memory in ``crew_kwargs["memory"]``.

    It used to mirror the BUG instead — setting ``agent.memory`` on each agent,
    which only works on a SimpleNamespace. The real function's attempt to do
    that raises on the pydantic Agent and is swallowed, so a mock that "worked"
    kept the whole test file green while chat memory was dead.
    """
    mem_service = MagicMock()
    mem_service.fetch_memory_backend_config = AsyncMock(
        return_value={"backend_type": "databricks"}
    )
    mem_service.generate_crew_id = MagicMock(return_value="g1_crew_abcd1234")
    mem_service.setup_storage_directory = MagicMock()
    mem_service.create_unified_storage = AsyncMock(return_value=MagicMock())
    mem_service.resolve_memory_llm_override = AsyncMock(return_value=None)

    def _configure(crew_kwargs, *a, **k):
        crew_kwargs["memory"] = (
            MagicMock(name="UnifiedMemory") if sets_memory else False
        )
        return crew_kwargs

    mem_service.configure_crew_memory_components = MagicMock(side_effect=_configure)

    cfg_builder = MagicMock()
    cfg_builder.check_memory_disabled_by_backend_config = MagicMock(
        return_value=disabled_config
    )

    embedder_builder = MagicMock()
    embedder_builder.configure_embedder = AsyncMock(
        side_effect=lambda ck: (ck, MagicMock(name="embedder"), None)
    )

    return (
        patch.multiple(
            "src.services.memory.run.crew_memory",
            CrewMemoryService=MagicMock(return_value=mem_service),
        ),
        patch(
            "src.services.execution.config.crew_config_builder.CrewConfigBuilder",
            MagicMock(return_value=cfg_builder),
        ),
        patch(
            "src.services.execution.config.embedder_config_builder.EmbedderConfigBuilder",
            MagicMock(return_value=embedder_builder),
        ),
        patch("src.schemas.memory_backend.MemoryBackendConfig", MagicMock()),
        mem_service,
    )


def history_row(mtype, content):
    return SimpleNamespace(message_type=mtype, content=content)


def history_patches(messages):
    """Patch routed_scoped_session + ChatHistoryRepository to return ``messages``."""

    @asynccontextmanager
    async def _fake_session():
        yield MagicMock(name="db_session")

    for message in reversed(messages):
        if message.message_type == "user":
            message.id = "current"
            break
    repo = MagicMock()
    # The preamble fetches the most-recent window via get_recent_by_session_and_group.
    repo.get_recent_by_session_and_group = AsyncMock(return_value=messages)
    repo.get_by_session_and_group = AsyncMock(return_value=messages)
    return patch("src.db.session.routed_scoped_session", _fake_session), patch(
        "src.repositories.chat_history_repository.ChatHistoryRepository",
        MagicMock(return_value=repo),
    )


def cfg_ctx(session_id="sess-1"):
    config = SimpleNamespace(
        session_id=session_id, inputs={"chat_user_message_id": "current"}
    )
    ctx = SimpleNamespace(group_ids=["g1"])
    return config, ctx


def genie_mcp_tool(space_id="01ef"):
    """A managed-Genie MCP tool whose adapter URL carries the space id."""
    adapter = SimpleNamespace(
        server_url=f"https://w.databricks.com/api/2.0/mcp/genie/{space_id}"
    )
    return SimpleNamespace(_mcp_tool_wrapper=SimpleNamespace(adapter=adapter))


def genie_tool_stub():
    """A custom GenieTool starting with no configured space id."""
    tool = MagicMock()
    tool.name = "GenieTool"
    tool._space_id = None
    return tool


def agent_with_tools(tools):
    return SimpleNamespace(tools=tools)


def bus_event(**kw):
    """A bus event with the given identity fields (others default to None)."""
    defaults = dict(
        agent_id=None, agent=None, from_agent=None, agent_role=None, tool_name="t"
    )
    defaults.update(kw)
    return SimpleNamespace(**defaults)


SENTINEL_AGENT = SimpleNamespace(id="aid-1", role="Assistant")


def matches_this_run(
    event,
    source,
    *,
    agent=SENTINEL_AGENT,
    agent_id="aid-1",
    role_lower="assistant",
    agent_llm=None,
):
    return LightAgentService._event_matches_run(
        event,
        source,
        RunIdentity(
            agent=agent,
            agent_id=agent_id,
            role_lower=role_lower,
            agent_llm=agent_llm,
        ),
    )


def fake_isolated_session(opens: list):
    """Mimic get_isolated_db_session(): an async context manager that records
    each open and yields a fresh AsyncMock session."""

    class _Ctx:
        def __init__(self):
            self.session = AsyncMock(name=f"isolated-session-{len(opens)}")

        async def __aenter__(self):
            opens.append(self.session)
            return self.session

        async def __aexit__(self, *a):
            return False

    return _Ctx


def capture_trace_service(captured: list, fail_first: bool = False):
    """Fake ExecutionTraceService class capturing (session, verify_flag, data)."""
    calls = {"n": 0}

    class _FakeService:
        def __init__(self, session):
            self._session = session

        async def create_trace(self, trace_data, verify_execution_exists=True):
            calls["n"] += 1
            if fail_first and calls["n"] == 1:
                raise RuntimeError("db hiccup")
            captured.append((self._session, verify_execution_exists, dict(trace_data)))
            return SimpleNamespace(run_id=42)

    return _FakeService
