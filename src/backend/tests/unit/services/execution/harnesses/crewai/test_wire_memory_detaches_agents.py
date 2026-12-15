"""Wiring recall into a CrewAI crew must also stop CrewAI's own agent recall.

CrewAI reads ``agent.memory`` in its recall and formats every match's full
content into the prompt. The bounded provider is the only recall that should
reach the prompt, so ``wire_memory`` clears each agent's ``memory`` once the
provider is attached.
"""

from types import SimpleNamespace

from src.services.execution.harnesses.crewai.memory import wire_memory


def _crew(*agent_memories):
    agents = [SimpleNamespace(memory=m) for m in agent_memories]
    return SimpleNamespace(agents=agents, context_providers=[], output_sinks=[])


def test_provider_wiring_clears_agent_memory():
    crew = _crew(object(), object())
    provider = lambda **_: "block"  # noqa: E731 — a stand-in provider

    wire_memory(crew, provider=provider)

    assert crew.context_providers == [provider]
    assert all(agent.memory is None for agent in crew.agents)


def test_sink_only_wiring_leaves_agent_memory_alone():
    memory = object()
    crew = _crew(memory)

    wire_memory(crew, sink=lambda **_: None)

    assert crew.agents[0].memory is memory


def test_agents_without_memory_are_untouched_and_nothing_breaks():
    crew = _crew(None)

    wire_memory(crew, provider=lambda **_: "block")

    assert crew.agents[0].memory is None
