"""LightAgentService._attach_memory: the chat agent's cognitive-memory wiring (on by default, off via the toggle)."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.services.chat.service import LightAgentService

from .light_agent_support import chat_config, chat_turn, memory_patches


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
    p_service, p_cfg, p_emb, p_mbc, mem_service = memory_patches()
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        memory = await LightAgentService()._attach_memory(
            agent, chat_turn({"role": "Assistant"}, chat_config(), logs.append)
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
    p_service, p_cfg, p_emb, p_mbc, mem_service = memory_patches()
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        await LightAgentService()._attach_memory(
            agent,
            chat_turn(
                {"role": "Assistant", "memory": False}, chat_config(), logs.append
            ),
        )
    assert agent.memory is None
    mem_service.fetch_memory_backend_config.assert_not_called()
    assert any("disabled" in m.lower() for m in logs)


@pytest.mark.asyncio
async def test_attach_memory_noop_for_disabled_configuration():
    """The 'Disabled Configuration' backend → no memory attached (returns before
    building storage)."""
    agent = SimpleNamespace(memory=None, id="aid-1")
    p_service, p_cfg, p_emb, p_mbc, mem_service = memory_patches(disabled_config=True)
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        await LightAgentService()._attach_memory(
            agent, chat_turn({"role": "Assistant"}, chat_config(), logs.append)
        )
    assert agent.memory is None
    mem_service.create_unified_storage.assert_not_called()
    mem_service.configure_crew_memory_components.assert_not_called()


@pytest.mark.asyncio
async def test_attach_memory_best_effort_on_failure():
    """Any failure during memory setup is swallowed — the agent is left
    memory-less and the chat still answers."""
    agent = SimpleNamespace(memory=None, id="aid-1")
    p_service, p_cfg, p_emb, p_mbc, mem_service = memory_patches()
    mem_service.fetch_memory_backend_config = AsyncMock(
        side_effect=RuntimeError("db down")
    )
    logs = []
    with p_service, p_cfg, p_emb, p_mbc:
        # Must not raise.
        await LightAgentService()._attach_memory(
            agent, chat_turn({"role": "Assistant"}, chat_config(), logs.append)
        )
    assert agent.memory is None
