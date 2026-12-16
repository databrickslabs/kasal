"""CrewAI's Agent.kickoff auto-save must run cleanly against Kasal's Memory.

On the CrewAI engine ``agent.memory`` is Kasal's ``Memory``; ``Agent.kickoff``
calls ``agent.memory.extract_memories(raw)`` then ``remember_many``. The method
was missing, so every chat turn logged an ERROR. Kasal persists the turn itself
(``run/persist.py``), so the CrewAI save must store nothing — a real extraction
would write every turn twice.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from src.services.memory.engine.memory import InMemoryStorage, Memory


def test_memory_extract_memories_returns_nothing():
    mem = Memory(storage=InMemoryStorage(), analyze_on_save=False)
    assert mem.extract_memories("Input: q\nAgent: a\nResult: r") == []


def test_graph_memory_extract_memories_returns_nothing():
    from src.services.memory.engine.graph_memory import GraphMemory

    assert GraphMemory.extract_memories(MagicMock(), "anything") == []


def test_crewai_kickoff_save_is_a_clean_noop():
    crewai_agent = pytest.importorskip("crewai.agent.core")
    storage = InMemoryStorage()
    mem = Memory(storage=storage, analyze_on_save=False)
    fake_agent = SimpleNamespace(memory=mem, role="Assistant", _logger=MagicMock())

    crewai_agent.Agent._save_kickoff_to_memory(fake_agent, "hello", "world")

    fake_agent._logger.log.assert_not_called()
    assert storage.list_records() == []
