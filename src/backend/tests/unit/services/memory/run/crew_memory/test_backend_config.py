"""CrewMemoryService reading the active memory backend config and building backends from it."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.memory.run.crew_memory import CrewMemoryService


class TestFetchMemoryBackendConfig:
    """Tests for fetch_memory_backend_config."""

    @pytest.mark.asyncio
    async def test_returns_none_when_no_active_config(self):
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = None

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_for_no_active_config_second(self):
        # Updated for app-modes: service no longer checks enable_short_term etc.
        # A None return from get_active_config means "no backend configured".
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = None  # no active backend

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_config_dict_for_enabled_config(self):
        # Updated for app-modes: config dict no longer includes enable_short_term etc.
        # Only backend_type, databricks_config, and lakebase_config are included.
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_active = MagicMock()
        mock_active.backend_type.value = "databricks"
        mock_active.databricks_config = {"endpoint": "ep1"}
        mock_active.lakebase_config = None
        mock_active.cognitive_config = None
        mock_active.custom_config = None
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = mock_active

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is not None
        assert result["backend_type"] == "databricks"
        assert "databricks_config" in result

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        service = CrewMemoryService({"group_id": "grp1"})

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.side_effect = Exception("DB error")
            result = await service.fetch_memory_backend_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_active_config_returned_as_dict(self):
        """Active config is returned as a dict with backend_type key."""
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_active = MagicMock()
        mock_active.backend_type.value = "default"
        mock_active.databricks_config = None
        mock_active.lakebase_config = None
        mock_active.cognitive_config = None
        mock_active.custom_config = None
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = mock_active

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is not None
        assert result["backend_type"] == "default"


class TestCreateMemoryBackends:
    """Tests for create_memory_backends."""

    @pytest.mark.asyncio
    async def test_converts_databricks_config_dict_to_object(self):
        # Updated for app-modes: use memory_index instead of short_term/long_term/entity_index
        service = CrewMemoryService({"execution_id": "job_1"})
        memory_backend_config = {
            "backend_type": "databricks",
            "databricks_config": {
                "endpoint_name": "ep",
                "memory_index": "cat.sch.unified",
            },
        }

        with patch(
            "src.services.memory.run.unified_storage.MemoryBackendFactory.create_unified_storage",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ) as mock_factory:
            result = await service.create_memory_backends(
                memory_backend_config=memory_backend_config,
                crew_id="crew_1",
                embedder=None,
            )

        assert mock_factory.called
        assert "unified" in result

    @pytest.mark.asyncio
    async def test_converts_lakebase_config_dict_to_object(self):
        # Updated for app-modes: use memory_table instead of old per-type tables
        service = CrewMemoryService({"execution_id": "job_1"})
        memory_backend_config = {
            "backend_type": "lakebase",
            "lakebase_config": {
                "memory_table": "crew_memory",
            },
        }

        with patch(
            "src.services.memory.run.unified_storage.MemoryBackendFactory.create_unified_storage",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ) as mock_factory:
            result = await service.create_memory_backends(
                memory_backend_config=memory_backend_config,
                crew_id="crew_1",
                embedder=None,
            )

        assert mock_factory.called
        assert "unified" in result

    @pytest.mark.asyncio
    async def test_passes_job_id_to_factory(self):
        # Updated for app-modes: create_memory_backends delegates to create_unified_storage
        # which uses execution_id from self.config as job_id
        service = CrewMemoryService({"execution_id": "my_job_id"})
        memory_backend_config = {
            "backend_type": "default",
        }

        with patch(
            "src.services.memory.run.unified_storage.MemoryBackendFactory.create_unified_storage",
            new_callable=AsyncMock,
            return_value=None,  # DEFAULT backend returns None
        ) as mock_factory:
            await service.create_memory_backends(
                memory_backend_config=memory_backend_config,
                crew_id="crew_1",
                embedder=None,
            )

        assert mock_factory.called
        call_kwargs = mock_factory.call_args[1]
        assert call_kwargs.get("job_id") == "my_job_id"
