"""Memory backend routers: memory stats, crew memory clearing, the default config and local store."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.api.memory_backend import configs_router, records_router
from src.core.exceptions import BadRequestError, ForbiddenError
from src.schemas.memory_backend import MemoryBackendType

from .support import admin_ctx, patch_admin, regular_ctx


class TestGetMemoryStats:
    @pytest.mark.asyncio
    async def test_returns_stats(self):
        from src.api.memory_backend.records_router import get_memory_stats

        svc = AsyncMock()
        svc.get_memory_stats = AsyncMock(return_value={"total": 42})

        result = await get_memory_stats(
            crew_id="crew123",
            group_context=admin_ctx(),
            service=svc,
        )
        assert result["total"] == 42
        svc.get_memory_stats.assert_awaited_once_with("g1", "crew123")


class TestClearCrewMemory:
    @pytest.mark.asyncio
    async def test_raises_bad_request_when_no_memory_types(self):
        """clear_crew_memory raises BadRequestError when no memory_types provided."""
        with pytest.raises(BadRequestError):
            await records_router.clear_crew_memory(
                crew_id="crew1",
                request={},
                group_context=admin_ctx(),
            )

    @pytest.mark.asyncio
    async def test_success_with_memory_types(self):
        result = await records_router.clear_crew_memory(
            crew_id="crew1",
            request={"memory_types": ["short_term", "long_term"]},
            group_context=admin_ctx(),
        )
        assert result["success"] is True
        assert "crew1" in result["message"]


class TestSaveDefaultConfig:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        from src.api.memory_backend.configs_router import save_default_config

        svc = AsyncMock()

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await save_default_config(
                    request={},
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_creates_active_default_config_with_cognitive_tuning(self):
        """Local save must persist an ACTIVE DEFAULT config carrying the
        cognitive tuning, so crew execution loads it (the whole fix)."""
        from uuid import uuid4

        from src.api.memory_backend.configs_router import save_default_config
        from src.models.memory_backend import MemoryBackend

        mock_backend = MagicMock(spec=MemoryBackend)
        mock_backend.id = uuid4()

        svc = AsyncMock()
        svc.get_memory_backends = AsyncMock(return_value=[])
        svc.replace_memory_backend = AsyncMock(return_value=mock_backend)
        svc.set_default_backend = AsyncMock()

        cognitive = {
            "memory_llm_model": "databricks-claude-haiku-4-5",
            "query_analysis_threshold": 99977,
            "exploration_budget": 0,
        }
        with patch_admin(True):
            result = await save_default_config(
                request={"cognitive_config": cognitive},
                group_context=admin_ctx(),
                service=svc,
            )

        assert result["success"] is True
        # The config handed to replace_memory_backend is a DEFAULT backend that
        # carries the cognitive tuning (so get_active_config later loads it).
        created = svc.replace_memory_backend.await_args.args[1]
        assert created.backend_type == MemoryBackendType.DEFAULT
        assert created.cognitive_config is not None
        assert (
            created.cognitive_config.memory_llm_model == "databricks-claude-haiku-4-5"
        )
        assert created.cognitive_config.query_analysis_threshold == 99977
        assert created.cognitive_config.exploration_budget == 0
        svc.replace_memory_backend.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_creates_config_without_cognitive_tuning(self):
        from uuid import uuid4

        from src.api.memory_backend.configs_router import save_default_config
        from src.models.memory_backend import MemoryBackend

        mock_backend = MagicMock(spec=MemoryBackend)
        mock_backend.id = uuid4()
        svc = AsyncMock()
        svc.get_memory_backends = AsyncMock(return_value=[])
        svc.replace_memory_backend = AsyncMock(return_value=mock_backend)
        svc.set_default_backend = AsyncMock()

        with patch_admin(True):
            result = await save_default_config(
                request={},
                group_context=admin_ctx(),
                service=svc,
            )

        assert result["success"] is True
        created = svc.replace_memory_backend.await_args.args[1]
        assert created.cognitive_config is None


class TestLocalDefaultStoreReadDelete:
    def test_browse_returns_empty_when_store_missing(self, tmp_path):
        from src.api.memory_backend.record_browsers import _browse_default_records

        with patch(
            "src.api.memory_backend.record_browsers.local_memory_store_dir",
            return_value=tmp_path / "nope",
        ):
            result = _browse_default_records(
                group_id="g", scope=None, limit=10, offset=0
            )
        # Returns (records, total) so the client can paginate.
        assert result == ([], 0)

    def test_browse_reads_the_group_store_and_passes_scope(self, tmp_path):
        """Reads the ONE deterministic group store and forwards the scope filter
        (workspace=/group, session=/group/session) to the storage layer.

        Also returns the full store count as ``total`` (via ``storage.count``)
        so the browser knows how many pages exist beyond the one returned.

        This test used to mock ``src.services.memory.engine.Memory`` — the very thing
        that had broken. The real call built a bare ``Memory()`` under
        ``CREWAI_STORAGE_DIR``, which since crewAI's removal defaults to an
        in-process dict, so the browser reported an EMPTY store (0 shown against
        13 on disk) while this stayed green. It now mocks the storage class the
        runtime actually writes through, and requires the memory.db to exist.
        """
        from src.api.memory_backend.record_browsers import _browse_default_records

        store = tmp_path / "kasal_default_g"
        store.mkdir()
        (store / "memory.db").touch()  # the real store file must exist
        storage = MagicMock()
        storage.list_records.return_value = ["rec"]
        storage.count.return_value = 412

        with (
            patch(
                "src.api.memory_backend.record_browsers.local_memory_store_dir",
                return_value=store,
            ),
            patch(
                "src.services.memory.storage.local.LocalStorageBackend",
                return_value=storage,
            ),
            patch(
                "src.api.memory_backend.record_browsers._memory_record_to_dict",
                return_value={"created_at": "2026-01-01", "metadata": {}},
            ),
        ):
            records, total = _browse_default_records(
                group_id="g", scope="/g/sess1", limit=10, offset=0
            )

        assert len(records) == 1
        # `total` reflects the full store count, not just the returned page.
        assert total == 412
        storage.list_records.assert_called_once()
        assert storage.list_records.call_args.kwargs.get("scope_prefix") == "/g/sess1"
        assert storage.count.call_args.kwargs.get("scope_prefix") == "/g/sess1"

    def test_browse_returns_nothing_when_the_db_file_is_absent(self, tmp_path):
        """A store directory left over from the LanceDB era has no memory.db."""
        from src.api.memory_backend.record_browsers import _browse_default_records

        store = tmp_path / "kasal_default_g"
        (store / "memory" / "memories.lance").mkdir(parents=True)  # legacy leftover
        with patch(
            "src.api.memory_backend.record_browsers.local_memory_store_dir",
            return_value=store,
        ):
            assert _browse_default_records(
                group_id="g", scope=None, limit=10, offset=0
            ) == ([], 0)

    def test_scoped_delete_uses_the_real_store(self, tmp_path):
        """The scoped delete had the same defect as browse: it reported 0 while
        removing nothing."""
        from src.api.memory_backend.record_browsers import _delete_default_records

        store = tmp_path / "kasal_default_g"
        store.mkdir()
        (store / "memory.db").touch()
        storage = MagicMock()
        storage.delete.return_value = 7

        with (
            patch(
                "src.api.memory_backend.record_browsers.local_memory_store_dir",
                return_value=store,
            ),
            patch(
                "src.services.memory.storage.local.LocalStorageBackend",
                return_value=storage,
            ),
        ):
            deleted = _delete_default_records(group_id="g", scope="/g/sess1")

        assert deleted == 7
        assert storage.delete.call_args.kwargs.get("scope_prefix") == "/g/sess1"

    def test_delete_returns_zero_when_store_missing(self, tmp_path):
        from src.api.memory_backend.record_browsers import _delete_default_records

        with patch(
            "src.api.memory_backend.record_browsers.local_memory_store_dir",
            return_value=tmp_path / "nope",
        ):
            assert _delete_default_records(group_id="g", scope=None) == 0


class TestSwitchToDisabledMode:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        svc = AsyncMock()

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await configs_router.switch_to_disabled_mode(
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_success(self):
        svc = AsyncMock()
        svc.delete_all_and_create_disabled = AsyncMock(
            return_value={"success": True, "message": "Done"}
        )

        with patch_admin(True):
            result = await configs_router.switch_to_disabled_mode(
                group_context=admin_ctx(),
                service=svc,
            )
        assert result["success"] is True
