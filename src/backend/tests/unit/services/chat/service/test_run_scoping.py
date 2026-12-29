"""Workspace resolution, the transport LLM, and attributing bus events to this run."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from src.services.chat.run_handlers import RunIdentity
from src.services.chat.service import LightAgentService

from .light_agent_support import bus_event, matches_this_run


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


def test_match_by_llm_source_when_no_agent_attribution():
    """Native MCP/function tool events arrive with from_agent nulled and a blank
    agent_id; the LLM-instance source is what attributes them to this run."""
    llm = MagicMock(name="agent.llm")
    # Event carries NO agent identity (the regression case).
    assert matches_this_run(bus_event(), source=llm, agent_llm=llm) is True


def test_no_match_for_other_runs_llm_source():
    """A concurrent chat run's LLM instance must NOT match this run."""
    our_llm, other_llm = MagicMock(), MagicMock()
    assert matches_this_run(bus_event(), source=other_llm, agent_llm=our_llm) is False


def test_match_by_agent_id():
    assert (
        matches_this_run(bus_event(agent_id="aid-1"), source=None, agent_id="aid-1")
        is True
    )
    assert (
        matches_this_run(bus_event(agent_id="aid-2"), source=None, agent_id="aid-1")
        is False
    )


def test_match_by_agent_identity_and_role():
    agent = SimpleNamespace(id="aid-1", role="Assistant")
    assert matches_this_run(bus_event(agent=agent), source=None, agent=agent) is True
    assert matches_this_run(bus_event(agent_role="Assistant"), source=None) is True


def test_no_match_when_nothing_identifies_the_run():
    """No source, no agent_id, no agent, no role → not ours (gets dropped+logged)."""
    assert matches_this_run(bus_event(), source=None, agent_llm=MagicMock()) is False
