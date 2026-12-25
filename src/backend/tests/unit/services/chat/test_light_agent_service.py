"""
Unit tests for ``LightAgentService._attach_memory`` — the chat/light agent's
cognitive-memory wiring.

The light path composes the EXISTING public ``CrewMemoryService`` building blocks
(no changes to the crew path) to build + attach a unified ``Memory`` to the single
agent, so ``Agent.kickoff_async`` auto-recalls and persists. Memory is ON by
default; the chat "No memory" toggle arrives as ``agent_spec['memory'] is False``.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.chat.run_handlers import RunIdentity
from src.services.chat.service import LightAgentService
from src.services.chat.turn_setup import ChatTurn


def _turn(agent_spec, config, log, *, group_id="g1", prompt="hi"):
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


def _config(session_id="sess-1", workspace_scope=True, model="m"):
    return SimpleNamespace(
        session_id=session_id,
        memory_workspace_scope=workspace_scope,
        model=model,
    )


def _patches(*, disabled_config=False, storage=MagicMock(), sets_memory=True):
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
    mem_service.create_unified_storage = AsyncMock(return_value=storage)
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


@pytest.mark.asyncio
async def test_attach_memory_returns_the_memory_it_built():
    """With a configured backend, a unified Memory is built and RETURNED.

    It must be returned, not read back off the agent. This test previously used
    a SimpleNamespace agent and asserted ``agent.memory is not None`` — which a
    namespace accepts happily, so it stayed green while the real engine Agent (a
    pydantic model with no ``memory`` field and no extra="allow") raised

        ValueError: "Agent" object has no field "memory"

    inside _attach_crew_memory_to_agents, which swallows it at debug level. The
    Memory was built correctly on every chat run and discarded one line later:
    chat had no recall or persistence while crews — which never read
    agent.memory — worked fine.
    """
    from src.services.execution.runtime.agent import Agent

    agent = Agent(role="Assistant", goal="g", backstory="b")  # the REAL class
    p_service, p_cfg, p_emb, p_mbc, mem_service = _patches()
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        memory = await LightAgentService()._attach_memory(
            agent, _turn({"role": "Assistant"}, _config(), logs.append)
        )
    assert memory is not None and memory not in (True, False)
    mem_service.configure_crew_memory_components.assert_called_once()
    assert any("Memory enabled" in m for m in logs)


@pytest.mark.asyncio
async def test_engine_agent_cannot_hold_a_memory_attribute():
    """Pins the constraint the bug hinged on, so a future 'just set it on the
    agent' change fails loudly here instead of silently losing memory."""
    from src.services.execution.runtime.agent import Agent

    agent = Agent(role="Assistant", goal="g", backstory="b")
    with pytest.raises(ValueError):
        agent.memory = object()


@pytest.mark.asyncio
async def test_attach_memory_skipped_when_agent_memory_disabled():
    """The chat 'No memory' toggle (agent_spec['memory'] is False) skips setup
    entirely — no CrewMemoryService work, agent stays memory-less."""
    agent = SimpleNamespace(memory=None, id="aid-1")
    p_service, p_cfg, p_emb, p_mbc, mem_service = _patches()
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        await LightAgentService()._attach_memory(
            agent, _turn({"role": "Assistant", "memory": False}, _config(), logs.append)
        )
    assert agent.memory is None
    mem_service.fetch_memory_backend_config.assert_not_called()
    assert any("disabled" in m.lower() for m in logs)


@pytest.mark.asyncio
async def test_attach_memory_noop_for_disabled_configuration():
    """The 'Disabled Configuration' backend → no memory attached (returns before
    building storage)."""
    agent = SimpleNamespace(memory=None, id="aid-1")
    p_service, p_cfg, p_emb, p_mbc, mem_service = _patches(disabled_config=True)
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        await LightAgentService()._attach_memory(
            agent, _turn({"role": "Assistant"}, _config(), logs.append)
        )
    assert agent.memory is None
    mem_service.create_unified_storage.assert_not_called()
    mem_service.configure_crew_memory_components.assert_not_called()


@pytest.mark.asyncio
async def test_attach_memory_best_effort_on_failure():
    """Any failure during memory setup is swallowed — the agent is left
    memory-less and the chat still answers."""
    agent = SimpleNamespace(memory=None, id="aid-1")
    p_service, p_cfg, p_emb, p_mbc, mem_service = _patches()
    mem_service.fetch_memory_backend_config = AsyncMock(
        side_effect=RuntimeError("db down")
    )
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        # Must not raise.
        await LightAgentService()._attach_memory(
            agent, _turn({"role": "Assistant"}, _config(), logs.append)
        )
    assert agent.memory is None


# ── Conversation history (cross-turn recall) ─────────────────────────────────
from contextlib import (  # noqa: E402 - import follows module initialization
    asynccontextmanager,
)


def _msg(mtype, content):
    return SimpleNamespace(message_type=mtype, content=content)


def _history_patches(messages):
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


def _cfg_ctx(session_id="sess-1"):
    config = SimpleNamespace(
        session_id=session_id, inputs={"chat_user_message_id": "current"}
    )
    ctx = SimpleNamespace(group_ids=["g1"])
    return config, ctx


@pytest.mark.asyncio
async def test_preamble_builds_transcript_excluding_current_turn():
    """Prior turns become a transcript; the current turn (last user row + its
    Thinking.../[ui-card] placeholders) and placeholder rows are excluded."""
    messages = [
        _msg("user", "my name is ada lovelace"),
        _msg("assistant", "Thinking..."),
        _msg("assistant", "[ui-card]"),
        _msg("assistant", "Hello Ada Lovelace! Nice to meet you."),
        _msg("user", "who am i"),  # <- current turn (last user)
        _msg("assistant", "Thinking..."),
    ]
    p_sess, p_repo = _history_patches(messages)
    config, ctx = _cfg_ctx()
    with p_sess, p_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    assert "User: my name is ada lovelace" in out
    assert "Assistant: Hello Ada Lovelace! Nice to meet you." in out
    assert "who am i" not in out  # current turn excluded
    assert "Thinking..." not in out and "[ui-card]" not in out


@pytest.mark.asyncio
async def test_preamble_keeps_user_facts_when_bloated_by_assistant_output():
    """A user fact stated early must survive even when many large assistant turns
    follow — user turns are never dropped, old assistant turns are."""
    big = "X" * 5000  # bloated assistant output
    messages = [_msg("user", "my name is ada lovelace")]
    for i in range(12):
        messages.append(_msg("assistant", f"{big} deck {i}"))
        messages.append(_msg("user", f"make slide {i}"))
    messages.append(_msg("user", "what is my name"))  # current turn
    messages.append(_msg("assistant", "Thinking..."))

    p_sess, p_repo = _history_patches(messages)
    config, ctx = _cfg_ctx()
    with p_sess, p_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    # The early name fact is retained despite the bloat...
    assert "User: my name is ada lovelace" in out
    # ...all the intermediate user instructions are retained too...
    assert "User: make slide 0" in out
    assert "User: make slide 11" in out
    # ...the current turn is excluded...
    assert "what is my name" not in out
    # ...and the output stays within the character budget (assistant bloat
    # trimmed) — except for the MOST RECENT answer, which is kept whole and sits
    # outside the budget (it is what a follow-up refers to).
    last_answer = f"{big} deck 11"
    assert last_answer in out
    assert "X" * 300 + " deck 10" not in out  # older answers are still stubs
    assert len(out) - len(last_answer) <= 6000 + 400  # budget + header allowance


@pytest.mark.asyncio
async def test_preamble_empty_without_session_id():
    config, ctx = _cfg_ctx(session_id=None)
    out = await LightAgentService()._conversation_preamble(
        config, ctx, "g1", lambda *_: None
    )
    assert out == ""


@pytest.mark.asyncio
async def test_preamble_best_effort_on_repo_failure():
    """A history-fetch failure never breaks the chat — returns ''."""

    @asynccontextmanager
    async def _fake_session():
        yield MagicMock()

    repo = MagicMock()
    repo.get_by_session_and_group = AsyncMock(side_effect=RuntimeError("db down"))
    config, ctx = _cfg_ctx()
    with (
        patch("src.db.session.routed_scoped_session", _fake_session),
        patch(
            "src.repositories.chat_history_repository.ChatHistoryRepository",
            MagicMock(return_value=repo),
        ),
    ):
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    assert out == ""


@pytest.mark.asyncio
async def test_preamble_empty_when_no_prior_turns():
    """First message of a session → only the current user row exists → no preamble."""
    messages = [
        _msg("user", "my name is ada lovelace"),
        _msg("assistant", "Thinking..."),
    ]
    p_sess, p_repo = _history_patches(messages)
    config, ctx = _cfg_ctx()
    with p_sess, p_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    assert out == ""


# ── Genie MCP fixups (parity with crew/flow build_task_args) ──────────────────


def _genie_mcp_tool(space_id="01ef"):
    """A managed-Genie MCP tool whose adapter URL carries the space id."""
    adapter = SimpleNamespace(
        server_url=f"https://w.databricks.com/api/2.0/mcp/genie/{space_id}"
    )
    return SimpleNamespace(_mcp_tool_wrapper=SimpleNamespace(adapter=adapter))


def _genie_tool():
    """A custom GenieTool starting with no configured space id."""
    tool = MagicMock()
    tool.name = "GenieTool"
    tool._space_id = None
    return tool


def _agent_with_tools(tools):
    return SimpleNamespace(tools=tools)


def test_genie_fixups_bridge_space_id_to_genie_tool():
    """A picked Genie MCP server hands its space id to a co-assigned GenieTool. No
    output formatting is injected — the answer renders via the shared A2UI composer."""
    genie_tool = _genie_tool()
    agent = _agent_with_tools([_genie_mcp_tool("01efspace"), genie_tool])

    LightAgentService._apply_genie_mcp_fixups(agent)

    assert genie_tool._space_id == "01efspace"  # bridged from the MCP server URL


def test_genie_fixups_noop_without_genie_mcp():
    """No Genie MCP server attached → no space id set."""
    genie_tool = _genie_tool()
    agent = _agent_with_tools([genie_tool])

    LightAgentService._apply_genie_mcp_fixups(agent)

    assert genie_tool._space_id is None


def test_genie_fixups_handle_no_tools():
    """An agent with no tools is safe (catalog agents)."""
    agent = _agent_with_tools([])
    assert LightAgentService._apply_genie_mcp_fixups(agent) is None


# ── _build_mcp_configs — OBO token threading for chat MCP ─────────────────────


def test_build_mcp_configs_threads_obo_token():
    """With a user OBO token, both configs carry it so managed MCP (Genie) auths
    on behalf of the user, not the app SPN."""
    spec = {"role": "Assistant", "tool_configs": {"MCP_SERVERS": {"servers": ["g"]}}}
    mcp_config, call_config = LightAgentService._build_mcp_configs(
        spec, "grp-1", "USER_OBO_TOKEN"
    )
    assert mcp_config["group_id"] == "grp-1"
    assert mcp_config["user_token"] == "USER_OBO_TOKEN"
    assert call_config == {"group_id": "grp-1", "user_token": "USER_OBO_TOKEN"}
    # agent_spec is copied, not mutated.
    assert "user_token" not in spec


def test_build_mcp_configs_omits_token_when_absent():
    """No OBO token → user_token is omitted so SPN/PAT service auth still applies."""
    mcp_config, call_config = LightAgentService._build_mcp_configs(
        {"role": "Assistant"}, "grp-1", None
    )
    assert "user_token" not in mcp_config
    assert call_config == {"group_id": "grp-1"}


# ── _resolve_group_id — workspace scoping for chat (regression: MCP overrides) ─


def test_resolve_group_id_prefers_config_group_id_over_default_context():
    """Regression: when the runtime group_context lacks primary_group_id/group_ids
    (would yield "default"), the execution's authoritative config.group_id must win
    — otherwise workspace-scoped MCP servers resolve to 0 in chat "answer mode"."""
    config = SimpleNamespace(group_id="user_ws")
    ctx = SimpleNamespace(primary_group_id=None, group_ids=[])
    assert LightAgentService._resolve_group_id(config, ctx) == "user_ws"


def test_resolve_group_id_falls_back_to_primary_group_id():
    config = SimpleNamespace(group_id=None)
    ctx = SimpleNamespace(primary_group_id="pg", group_ids=["x"])
    assert LightAgentService._resolve_group_id(config, ctx) == "pg"


def test_resolve_group_id_falls_back_to_first_group_id():
    config = SimpleNamespace(group_id=None)
    ctx = SimpleNamespace(primary_group_id=None, group_ids=["g1", "g2"])
    assert LightAgentService._resolve_group_id(config, ctx) == "g1"


def test_resolve_group_id_skips_an_empty_leading_group_id():
    config = SimpleNamespace(group_id=None)
    ctx = SimpleNamespace(primary_group_id="", group_ids=["", "g2"])
    assert LightAgentService._resolve_group_id(config, ctx) == "g2"


@pytest.mark.parametrize(
    "ctx",
    [
        None,
        SimpleNamespace(primary_group_id=None, group_ids=[], group_email=None),
        # An email alone is not a workspace: nothing is derived from it.
        SimpleNamespace(
            primary_group_id=None,
            group_ids=[],
            group_email="person@example.com",
            current_user=SimpleNamespace(personal_group_id="user_person_1234abcd"),
        ),
    ],
)
def test_resolve_group_id_without_a_workspace_is_refused(ctx):
    """No "default" group and no workspace derived from the email. The turn
    already refuses this earlier (fill_tool_configs_from_catalog)."""
    config = SimpleNamespace(group_id=None)
    with pytest.raises(ValueError, match="no workspace"):
        LightAgentService._resolve_group_id(config, ctx)


# ── _event_matches_run — bus event → this run attribution ─────────────────────


def test_transport_llm_unwraps_crewai_adapter_for_streaming_and_events():
    """Chat must configure and match the transport, not CrewAI's outer adapter."""
    transport = SimpleNamespace(stream=False)
    adapter = SimpleNamespace(inner=transport, stream=False)

    resolved = LightAgentService._transport_llm(adapter)
    resolved.stream = True

    assert resolved is transport
    assert transport.stream is True
    assert adapter.stream is False
    agent = SimpleNamespace(id="agent-1", role="Assistant")
    event = SimpleNamespace(
        agent_id=None,
        agent=None,
        from_agent=None,
        agent_role=None,
    )
    assert LightAgentService._event_matches_run(
        event,
        source=transport,
        run=RunIdentity(
            agent=agent,
            agent_id="agent-1",
            role_lower="assistant",
            agent_llm=resolved,
        ),
    )


def test_transport_llm_keeps_kasal_transport_unchanged():
    transport = SimpleNamespace(stream=False)
    assert LightAgentService._transport_llm(transport) is transport


def _evt(**kw):
    """A bus event with the given identity fields (others default to None)."""
    defaults = dict(
        agent_id=None, agent=None, from_agent=None, agent_role=None, tool_name="t"
    )
    defaults.update(kw)
    return SimpleNamespace(**defaults)


_SENTINEL_AGENT = SimpleNamespace(id="aid-1", role="Assistant")


def _match(
    event,
    source,
    *,
    agent=_SENTINEL_AGENT,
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


def test_match_by_llm_source_when_no_agent_attribution():
    """Native MCP/function tool events arrive with from_agent nulled and a blank
    agent_id; the LLM-instance source is what attributes them to this run."""
    llm = MagicMock(name="agent.llm")
    # Event carries NO agent identity (the regression case).
    assert _match(_evt(), source=llm, agent_llm=llm) is True


def test_no_match_for_other_runs_llm_source():
    """A concurrent chat run's LLM instance must NOT match this run."""
    our_llm, other_llm = MagicMock(), MagicMock()
    assert _match(_evt(), source=other_llm, agent_llm=our_llm) is False


def test_match_by_agent_id():
    assert _match(_evt(agent_id="aid-1"), source=None, agent_id="aid-1") is True
    assert _match(_evt(agent_id="aid-2"), source=None, agent_id="aid-1") is False


def test_match_by_agent_identity_and_role():
    agent = SimpleNamespace(id="aid-1", role="Assistant")
    assert _match(_evt(agent=agent), source=None, agent=agent) is True
    assert _match(_evt(agent_role="Assistant"), source=None) is True


def test_no_match_when_nothing_identifies_the_run():
    """No source, no agent_id, no agent, no role → not ours (gets dropped+logged)."""
    assert _match(_evt(), source=None, agent_llm=MagicMock()) is False


# ---------------------------------------------------------------------------
# _RunTraceWriter — per-run batched trace persistence (perf W1.3)
# ---------------------------------------------------------------------------
from src.services.chat.service import (  # noqa: E402 - import follows module initialization
    _RunTraceWriter,
)


def _fake_isolated_session(opens: list):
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


def _capture_trace_service(captured: list, fail_first: bool = False):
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


@pytest.mark.asyncio
async def test_trace_writer_reuses_one_session_for_the_whole_run():
    """Regression: a fresh isolated connection used to be opened for EVERY
    tool/LLM event (~10-20 TCP+TLS+auth handshakes per chat answer on
    Lakebase). All of a run's persists must share ONE session."""
    opens: list = []
    captured: list = []

    with (
        patch("src.db.session.get_isolated_db_session", _fake_isolated_session(opens)),
        patch(
            "src.services.trace.ExecutionTraceService", _capture_trace_service(captured)
        ),
    ):
        writer = _RunTraceWriter()
        await writer.persist({"job_id": "j1", "event_type": "tool_usage"})
        await writer.persist({"job_id": "j1", "event_type": "llm_call"})
        await writer.persist({"job_id": "j1", "event_type": "response_run"})
        await writer.close()

    assert len(opens) == 1  # one connection for the run
    assert len({s for (s, _, _) in captured}) == 1  # all writes on that session
    assert opens[0].commit.await_count == 3  # each event still committed


@pytest.mark.asyncio
async def test_trace_writer_verifies_parent_once_and_carries_run_id():
    """The ExecutionHistory existence SELECT runs only for the first event;
    later events skip it and inherit the resolved run_id."""
    opens: list = []
    captured: list = []

    with (
        patch("src.db.session.get_isolated_db_session", _fake_isolated_session(opens)),
        patch(
            "src.services.trace.ExecutionTraceService", _capture_trace_service(captured)
        ),
    ):
        writer = _RunTraceWriter()
        await writer.persist({"job_id": "j1", "event_type": "tool_usage"})
        await writer.persist({"job_id": "j1", "event_type": "llm_call"})
        await writer.close()

    verify_flags = [v for (_, v, _) in captured]
    assert verify_flags == [True, False]
    assert captured[1][2].get("run_id") == 42  # carried from the first write


@pytest.mark.asyncio
async def test_trace_writer_drops_poisoned_session_and_reopens():
    """A failed write rolls back, drops the session, and the next persist
    reopens a fresh connection and re-verifies the parent row."""
    opens: list = []
    captured: list = []

    with (
        patch("src.db.session.get_isolated_db_session", _fake_isolated_session(opens)),
        patch(
            "src.services.trace.ExecutionTraceService",
            _capture_trace_service(captured, fail_first=True),
        ),
    ):
        writer = _RunTraceWriter()
        # Must not raise — a lost trace never fails the run.
        await writer.persist({"job_id": "j1", "event_type": "tool_usage"})
        await writer.persist({"job_id": "j1", "event_type": "llm_call"})
        await writer.close()

    assert len(opens) == 2  # poisoned session was replaced
    opens[0].rollback.assert_awaited()  # first write rolled back
    assert [v for (_, v, _) in captured] == [True]  # re-verified after reopen


@pytest.mark.asyncio
async def test_trace_writer_close_is_idempotent():
    opens: list = []
    with patch("src.db.session.get_isolated_db_session", _fake_isolated_session(opens)):
        writer = _RunTraceWriter()
        await writer.close()
        await writer.close()  # no session ever opened; must not raise
    assert opens == []


# ── Compaction summary must not be able to take the transcript down ──────────
# The preamble fetches two things: the chat history, and the session's running
# compaction summary. They shared one try/except, so any failure in the SECOND
# discarded the FIRST — the agent lost all cross-turn recall (it would not know
# the user's name stated two turns earlier) and said so only in a debug line.


@pytest.mark.asyncio
async def test_transcript_survives_a_failing_summary_lookup():
    messages = [
        _msg("user", "my name is ada lovelace"),
        _msg("assistant", "Hello Ada!"),
        _msg("user", "who am i"),  # current turn
    ]
    p_sess, p_repo = _history_patches(messages)

    broken = MagicMock()
    broken.get_by_id_and_group = AsyncMock(side_effect=RuntimeError("session row gone"))
    p_session_repo = patch(
        "src.repositories.chat_session_repository.ChatSessionRepository",
        MagicMock(return_value=broken),
    )

    config, ctx = _cfg_ctx()
    with p_sess, p_repo, p_session_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )

    assert "User: my name is ada lovelace" in out
    assert "Assistant: Hello Ada!" in out


@pytest.mark.asyncio
async def test_summary_is_applied_when_the_lookup_succeeds():
    """The enhancement still works: turns at/before summary_upto are dropped in
    favour of the summary block."""
    import datetime as _dt

    old = _dt.datetime(2020, 1, 1)
    new = _dt.datetime(2030, 1, 1)

    def _stamped(mtype, content, ts):
        m = _msg(mtype, content)
        m.timestamp = ts
        return m

    messages = [
        _stamped("user", "ancient turn about pears", old),
        _stamped("user", "my name is ada lovelace", new),
        _stamped("assistant", "Hello Ada!", new),
        _stamped("user", "who am i", new),  # current turn
    ]
    p_sess, p_repo = _history_patches(messages)

    record = SimpleNamespace(
        context_summary="Earlier: fruit talk.", context_summary_upto=old
    )
    repo = MagicMock()
    repo.get_by_id_and_group = AsyncMock(return_value=record)
    p_session_repo = patch(
        "src.repositories.chat_session_repository.ChatSessionRepository",
        MagicMock(return_value=repo),
    )

    config, ctx = _cfg_ctx()
    with p_sess, p_repo, p_session_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )

    assert "pears" not in out  # represented by the summary, not verbatim
    assert "User: my name is ada lovelace" in out


class TestRunTraceWriterRelease:
    """The light-agent run keeps its trace events on one private Lakebase session
    (``_RunTraceWriter``). That session MUST be released on every exit — including
    cancellation — or its connection is orphaned and GC-reaped as a
    "non-checked-in connection". These guard the release contract.
    """

    def test_close_is_idempotent_when_never_opened(self):
        import asyncio

        from src.services.chat.service import _RunTraceWriter

        writer = _RunTraceWriter()
        # Never opened a session: close() is a no-op and must not raise.
        asyncio.run(writer.close())

    def test_close_exits_ctx_once_then_noops(self):
        import asyncio

        from src.services.chat.service import _RunTraceWriter

        exits = []

        class _FakeCtx:
            async def __aexit__(self, *exc):
                exits.append(True)
                return False

        writer = _RunTraceWriter()
        writer._ctx = _FakeCtx()
        writer._session = object()

        async def _run():
            await writer.close()
            await writer.close()  # second call is a no-op (ctx already dropped)

        asyncio.run(_run())
        assert exits == [True]

    def test_run_releases_trace_writer_in_a_finally(self):
        """A cancelled run (CancelledError is BaseException, so `except Exception`
        never runs on it) must still release the session — hence a `finally`."""
        import inspect

        from src.services.chat.service import LightAgentService

        source = inspect.getsource(LightAgentService.run_light_agent_execution)
        assert "finally:" in source
        # The LAST finally in the method is the run's outermost teardown; the
        # trace writer must be closed there, not only on the success/except paths.
        tail = source[source.rindex("finally:") :]
        assert (
            "_trace_writer.close()" in tail
        ), "run_light_agent_execution must release the trace writer in its finally"
