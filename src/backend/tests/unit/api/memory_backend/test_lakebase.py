"""Memory backend routers: Lakebase connection test, table setup, stats and config save."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from src.core.exceptions import ForbiddenError

from .support import admin_ctx, patch_admin, regular_ctx


class TestTestLakbaseConnection:
    @pytest.mark.asyncio
    async def test_success_with_instance_name(self):
        from src.api.memory_backend.lakebase_router import test_lakebase_connection

        svc = AsyncMock()
        svc.test_lakebase_connection = AsyncMock(return_value={"success": True})

        result = await test_lakebase_connection(
            group_context=admin_ctx(),
            service=svc,
            request={"instance_name": "kasal-lakebase"},
        )
        assert result["success"] is True
        svc.test_lakebase_connection.assert_awaited_once_with(
            instance_name="kasal-lakebase"
        )

    @pytest.mark.asyncio
    async def test_success_without_request(self):
        from src.api.memory_backend.lakebase_router import test_lakebase_connection

        svc = AsyncMock()
        svc.test_lakebase_connection = AsyncMock(return_value={"success": True})

        result = await test_lakebase_connection(
            group_context=admin_ctx(),
            service=svc,
            request=None,
        )
        assert result["success"] is True
        svc.test_lakebase_connection.assert_awaited_once_with(instance_name=None)

    @pytest.mark.asyncio
    async def test_exception_returns_failure(self):
        from src.api.memory_backend.lakebase_router import test_lakebase_connection

        svc = AsyncMock()
        svc.test_lakebase_connection = AsyncMock(
            side_effect=Exception("connection refused")
        )

        result = await test_lakebase_connection(
            group_context=admin_ctx(),
            service=svc,
            request=None,
        )
        assert result["success"] is False
        assert "connection refused" in result["message"]


class TestInitializeLakebaseTables:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        from src.api.memory_backend.lakebase_router import initialize_lakebase_tables

        svc = AsyncMock()

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await initialize_lakebase_tables(
                    request={},
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_calls_service_with_defaults(self):
        # Updated for app-modes: initialize_lakebase_tables now uses memory_table
        # instead of short_term_table/long_term_table/entity_table
        from src.api.memory_backend.lakebase_router import initialize_lakebase_tables

        svc = AsyncMock()
        svc.initialize_lakebase_tables = AsyncMock(return_value={"success": True})

        with patch_admin(True):
            result = await initialize_lakebase_tables(
                request={},
                group_context=admin_ctx(),
                service=svc,
            )
        assert result["success"] is True
        svc.initialize_lakebase_tables.assert_awaited_once_with(
            embedding_dimension=1024,
            memory_table="crew_memory",
            instance_name=None,
        )

    @pytest.mark.asyncio
    async def test_calls_service_with_custom_values(self):
        # Updated for app-modes: uses memory_table instead of per-type tables
        from src.api.memory_backend.lakebase_router import initialize_lakebase_tables

        svc = AsyncMock()
        svc.initialize_lakebase_tables = AsyncMock(return_value={"success": True})

        with patch_admin(True):
            await initialize_lakebase_tables(
                request={
                    "instance_name": "my-lb",
                    "embedding_dimension": 768,
                    "memory_table": "custom_memory",
                },
                group_context=admin_ctx(),
                service=svc,
            )
        svc.initialize_lakebase_tables.assert_awaited_once_with(
            embedding_dimension=768,
            memory_table="custom_memory",
            instance_name="my-lb",
        )


class TestGetLakbaseTableStats:
    @pytest.mark.asyncio
    async def test_returns_stats(self):
        from src.api.memory_backend.lakebase_router import get_lakebase_table_stats

        svc = AsyncMock()
        svc.get_lakebase_table_stats = AsyncMock(return_value={"tables": {"st": 10}})

        result = await get_lakebase_table_stats(
            group_context=admin_ctx(),
            service=svc,
            instance_name=None,
        )
        assert result["tables"]["st"] == 10
        svc.get_lakebase_table_stats.assert_awaited_once_with(
            instance_name=None, group_id="g1"
        )

    @pytest.mark.asyncio
    async def test_passes_instance_name(self):
        from src.api.memory_backend.lakebase_router import get_lakebase_table_stats

        svc = AsyncMock()
        svc.get_lakebase_table_stats = AsyncMock(return_value={})

        await get_lakebase_table_stats(
            group_context=admin_ctx(),
            service=svc,
            instance_name="kasal-lb",
        )
        svc.get_lakebase_table_stats.assert_awaited_once_with(
            instance_name="kasal-lb", group_id="g1"
        )


class TestSaveLakbaseConfig:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        from src.api.memory_backend.lakebase_router import save_lakebase_config

        svc = AsyncMock()

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await save_lakebase_config(
                    request={},
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_creates_new_config(self):
        from uuid import uuid4

        from src.api.memory_backend.lakebase_router import save_lakebase_config
        from src.models.memory_backend import MemoryBackend

        mock_backend = MagicMock(spec=MemoryBackend)
        mock_backend.id = uuid4()

        svc = AsyncMock()
        svc.get_memory_backends = AsyncMock(return_value=[])
        svc.replace_memory_backend = AsyncMock(return_value=mock_backend)
        svc.set_default_backend = AsyncMock()

        with patch_admin(True):
            result = await save_lakebase_config(
                request={"lakebase_config": {"instance_name": "lb1"}},
                group_context=admin_ctx(),
                service=svc,
            )

        assert result["success"] is True
