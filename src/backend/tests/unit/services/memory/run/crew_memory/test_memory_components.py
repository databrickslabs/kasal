"""CrewMemoryService wiring the Memory object into the crew, including its LLM."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.memory_backend import MemoryBackendType
from src.services.memory.run.crew_memory import CrewMemoryService


class TestConfigureCrewMemoryComponents:
    """Tests for configure_crew_memory_components.

    Updated for app-modes: the method now takes a single ``storage`` arg
    (a StorageBackend or None) instead of the old ``memory_backends`` dict.
    """

    def _make_memory_config(self, backend_type_str):
        """Create a MemoryBackendConfig-like MagicMock for the given type."""

        cfg = MagicMock()
        cfg.backend_type = MemoryBackendType(backend_type_str)
        cfg.cognitive_config = None
        return cfg

    def _crewai_memory_mocks(self):
        """Return a dict of crewai module mocks."""
        mock_crewai_mem = MagicMock()
        mock_memory_instance = MagicMock()
        mock_crewai_mem.Memory = MagicMock(return_value=mock_memory_instance)
        return {
            "src.services.memory.engine": mock_crewai_mem,
        }

    def test_disables_memory_when_default_no_embedder(self):
        # DEFAULT backend with no embedder and no OPENAI_API_KEY → memory=False
        os.environ.pop("OPENAI_API_KEY", None)
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("default")

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs,
                memory_config,
                storage=None,
                crew_id="crew_1",
                custom_embedder=None,
            )

        assert result.get("memory") is False

    def test_configures_default_backend_with_custom_embedder(self):
        # With a custom embedder, Memory is created with the embedder
        service = CrewMemoryService({"execution_id": "job_1"})
        crew_kwargs = {}
        memory_config = self._make_memory_config("default")
        custom_embedder = MagicMock()

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs,
                memory_config,
                storage=None,
                crew_id="crew_1",
                custom_embedder=custom_embedder,
            )

        # Memory should be set (not False) since we have an embedder
        assert "memory" in result

    def test_configures_lakebase_with_storage(self):
        # LAKEBASE backend with a storage backend provided → Memory is built with storage
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("lakebase")
        mock_storage = MagicMock()

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=mock_storage, crew_id="crew_1"
            )

        assert "memory" in result

    def test_configures_databricks_with_storage(self):
        # DATABRICKS backend with storage provided → Memory is built with storage
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("databricks")
        mock_storage = MagicMock()

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=mock_storage, crew_id="crew_1"
            )

        assert "memory" in result

    def test_handles_import_error_gracefully(self):
        service = CrewMemoryService({})
        crew_kwargs = {"memory": True}
        memory_config = self._make_memory_config("databricks")

        # Simulate ImportError by setting crewai.memory to None
        with patch.dict("sys.modules", {"src.services.memory.engine": None}):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=MagicMock(), crew_id="crew_1"
            )
        # Should return crew_kwargs after error (memory=False)
        assert result is not None

    def test_handles_memory_construction_exception(self):
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("databricks")
        mock_storage = MagicMock()

        mocks = self._crewai_memory_mocks()
        mocks["src.services.memory.engine"].Memory.side_effect = RuntimeError(
            "Memory build failed"
        )
        with patch.dict("sys.modules", mocks):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=mock_storage, crew_id="crew_1"
            )
        # Should fall back to memory=False on exception
        assert result.get("memory") is False

    def test_no_storage_with_embedder_creates_memory(self):
        """Non-DEFAULT backend with no storage but embedder in crew_kwargs."""
        service = CrewMemoryService({})
        crew_kwargs = {"embedder": MagicMock()}

        from src.schemas.memory_backend import MemoryBackendType as MBT

        memory_config = self._make_memory_config("databricks")
        memory_config.backend_type = MBT.DATABRICKS

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=None, crew_id="crew_1"
            )

        assert result is not None


class TestMemoryLlmOverride:
    """``memory_llm_model`` must resolve to a CONFIGURED LLM instance, never a
    bare model string — a bare string makes CrewAI build an unconfigured OpenAI
    LLM and 401 on the placeholder key (regression for the memory-LLM override)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("has_tuning", [True, False])
    async def test_resolve_uses_default_without_override(self, has_tuning):
        service = CrewMemoryService({"group_id": "grp1"})
        mem_cfg = MagicMock()
        mem_cfg.cognitive_config = (
            MagicMock(memory_llm_model=None) if has_tuning else None
        )
        fake_llm = MagicMock(name="DefaultLLM")
        with (
            patch("src.utils.model_config.DEFAULT_ENGINE_MODEL", "configured-default"),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new=AsyncMock(return_value=fake_llm),
            ) as configure,
        ):
            result = await service.resolve_memory_llm_override(mem_cfg)
        configure.assert_awaited_once_with("configured-default", "grp1")
        assert result is fake_llm

    @pytest.mark.asyncio
    async def test_resolve_uses_session_model_without_override(self):
        from src.schemas.memory_backend import MemoryBackendConfig, MemoryBackendType

        service = CrewMemoryService({"group_id": "grp1", "model": "session-model"})
        mem_cfg = MemoryBackendConfig(backend_type=MemoryBackendType.DEFAULT)
        fake_llm = MagicMock(name="SessionLLM")
        with patch(
            "src.services.llm.manager.LLMManager.configure_kasal_llm",
            new=AsyncMock(return_value=fake_llm),
        ) as configure:
            result = await service.resolve_memory_llm_override(mem_cfg)
        configure.assert_awaited_once_with("session-model", "grp1")
        kwargs = service._build_memory_kwargs(
            crew_kwargs={"agents": []},
            custom_embedder=None,
            crew_id="session",
            memory_config=mem_cfg,
            memory_llm_override=result,
        )
        assert kwargs["llm"] is fake_llm

    @pytest.mark.asyncio
    async def test_resolve_builds_configured_instance_for_override(self):
        service = CrewMemoryService({"group_id": "grp1", "model": "session-model"})
        mem_cfg = MagicMock()
        mem_cfg.cognitive_config = MagicMock(
            memory_llm_model="databricks-claude-haiku-4-5"
        )
        fake_llm = MagicMock(name="ConfiguredLLM")
        with patch(
            "src.services.llm.manager.LLMManager.configure_kasal_llm",
            new=AsyncMock(return_value=fake_llm),
        ) as mock_cfg:
            result = await service.resolve_memory_llm_override(mem_cfg)
        mock_cfg.assert_awaited_once_with("databricks-claude-haiku-4-5", "grp1")
        assert result is fake_llm

    @pytest.mark.asyncio
    async def test_resolve_falls_back_to_none_on_error(self):
        service = CrewMemoryService({"group_id": "grp1"})
        mem_cfg = MagicMock()
        mem_cfg.cognitive_config = MagicMock(memory_llm_model="databricks-bad")
        with patch(
            "src.services.llm.manager.LLMManager.configure_kasal_llm",
            new=AsyncMock(side_effect=RuntimeError("model not found")),
        ):
            assert await service.resolve_memory_llm_override(mem_cfg) is None

    def test_build_kwargs_uses_override_instance_not_bare_string(self):
        """The fix: the configured instance is used as Memory's llm, and the bare
        model key never leaks into the Memory kwargs."""
        service = CrewMemoryService({"group_id": "grp1"})
        mem_cfg = MagicMock()
        cog = MagicMock()
        cog.model_dump.return_value = {
            "memory_llm_model": "databricks-claude-haiku-4-5",
            "exploration_budget": 0,
        }
        mem_cfg.cognitive_config = cog
        configured = MagicMock(name="ConfiguredLLM")

        kwargs = service._build_memory_kwargs(
            crew_kwargs={"agents": []},
            custom_embedder=None,
            crew_id="c",
            memory_config=mem_cfg,
            memory_llm_override=configured,
        )

        assert kwargs["llm"] is configured  # configured instance, not the string
        assert "memory_llm_model" not in kwargs  # bare key never passed to Memory
        assert kwargs.get("exploration_budget") == 0  # other cognitive knobs still map
