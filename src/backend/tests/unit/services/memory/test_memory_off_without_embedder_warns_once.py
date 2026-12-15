"""With no embedding backend, memory is off for the run and says so once.

Before, the run fell back to a local Ollama embedder and logged an error on every
memory lookup. Now there is one warning, and no lookup is attempted at all.
"""

import logging

from src.schemas.memory_backend import MemoryBackendConfig, MemoryBackendType
from src.services.memory.run.crew_memory import CrewMemoryService


def test_no_embedder_disables_memory_with_a_single_warning(monkeypatch, caplog):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    service = CrewMemoryService({"group_id": "g", "execution_id": "e"})
    memory_config = MemoryBackendConfig(backend_type=MemoryBackendType.DEFAULT)

    with caplog.at_level(logging.WARNING):
        result = service.configure_crew_memory_components(
            crew_kwargs={"memory": True},
            memory_config=memory_config,
            storage=None,
            crew_id="crew",
            custom_embedder=None,
        )

    assert result["memory"] is False
    disabled = [r for r in caplog.records if "Disabling memory" in r.getMessage()]
    assert len(disabled) == 1
    assert "memory is off for this run" in disabled[0].getMessage()
    assert not any("embedding failed" in r.getMessage() for r in caplog.records)
