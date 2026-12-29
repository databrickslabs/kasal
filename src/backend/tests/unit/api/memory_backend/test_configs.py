"""Memory backend routers: memory config create, read, update, delete and validation."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import ForbiddenError, NotFoundError
from src.schemas.memory_backend import (
    DatabricksMemoryConfig,
    MemoryBackendConfig,
    MemoryBackendCreate,
    MemoryBackendType,
)

from .support import AdminCtx, admin_ctx, patch_admin, regular_ctx


class TestCreateMemoryConfig:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        from src.api.memory_backend.configs_router import create_memory_config

        svc = AsyncMock()
        config = MagicMock(spec=MemoryBackendCreate)

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await create_memory_config(
                    config=config,
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_creates_and_validates_backend(self):
        from src.api.memory_backend.configs_router import create_memory_config
        from src.models.memory_backend import MemoryBackend

        mock_backend = MagicMock(spec=MemoryBackend)
        svc = AsyncMock()
        svc.create_memory_backend = AsyncMock(return_value=mock_backend)

        config = MagicMock(spec=MemoryBackendCreate)

        with patch_admin(True):
            with patch(
                "src.api.memory_backend.configs_router.MemoryBackendResponse"
            ) as mock_resp:
                mock_resp.model_validate.return_value = {"id": "1"}
                await create_memory_config(
                    config=config,
                    group_context=admin_ctx(),
                    service=svc,
                )
        svc.create_memory_backend.assert_awaited_once_with("g1", config)


class TestGetMemoryConfigs:
    @pytest.mark.asyncio
    async def test_returns_list(self):
        from src.api.memory_backend.configs_router import get_memory_configs

        mock_backends = [MagicMock(), MagicMock()]
        svc = AsyncMock()
        svc.get_memory_backends = AsyncMock(return_value=mock_backends)

        with patch(
            "src.api.memory_backend.configs_router.MemoryBackendResponse"
        ) as mock_resp:
            mock_resp.model_validate.side_effect = lambda b: b
            result = await get_memory_configs(
                request=MagicMock(),
                group_context=admin_ctx(),
                service=svc,
            )
        assert len(result) == 2
        svc.get_memory_backends.assert_awaited_once_with("g1")


class TestGetDefaultMemoryConfig:
    @pytest.mark.asyncio
    async def test_returns_none_when_no_default(self):
        from src.api.memory_backend.configs_router import get_default_memory_config

        svc = AsyncMock()
        svc.get_default_memory_backend = AsyncMock(return_value=None)

        result = await get_default_memory_config(
            group_context=admin_ctx(),
            service=svc,
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_config_when_found(self):
        from src.api.memory_backend.configs_router import get_default_memory_config

        mock_backend = MagicMock()
        svc = AsyncMock()
        svc.get_default_memory_backend = AsyncMock(return_value=mock_backend)

        with patch(
            "src.api.memory_backend.configs_router.MemoryBackendResponse"
        ) as mock_resp:
            mock_resp.model_validate.return_value = {"id": "default"}
            result = await get_default_memory_config(
                group_context=admin_ctx(),
                service=svc,
            )
        assert result == {"id": "default"}


class TestGetMemoryConfigById:
    @pytest.mark.asyncio
    async def test_raises_404_when_not_found(self):
        from src.api.memory_backend.configs_router import get_memory_config_by_id

        svc = AsyncMock()
        svc.get_memory_backend = AsyncMock(return_value=None)

        with pytest.raises(NotFoundError):
            await get_memory_config_by_id(
                backend_id="nonexistent",
                group_context=admin_ctx(),
                service=svc,
            )

    @pytest.mark.asyncio
    async def test_returns_backend_when_found(self):
        from src.api.memory_backend.configs_router import get_memory_config_by_id

        mock_backend = MagicMock()
        svc = AsyncMock()
        svc.get_memory_backend = AsyncMock(return_value=mock_backend)

        with patch(
            "src.api.memory_backend.configs_router.MemoryBackendResponse"
        ) as mock_resp:
            mock_resp.model_validate.return_value = {"id": "b1"}
            result = await get_memory_config_by_id(
                backend_id="b1",
                group_context=admin_ctx(),
                service=svc,
            )
        assert result == {"id": "b1"}


class TestUpdateMemoryConfig:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        from src.api.memory_backend.configs_router import update_memory_config

        svc = AsyncMock()

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await update_memory_config(
                    backend_id="b1",
                    update_data=MagicMock(),
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_raises_404_when_not_found(self):
        from src.api.memory_backend.configs_router import update_memory_config

        svc = AsyncMock()
        svc.update_memory_backend = AsyncMock(return_value=None)

        with patch_admin(True):
            with pytest.raises(NotFoundError):
                await update_memory_config(
                    backend_id="missing",
                    update_data=MagicMock(),
                    group_context=admin_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_returns_updated_backend(self):
        from src.api.memory_backend.configs_router import update_memory_config

        mock_backend = MagicMock()
        svc = AsyncMock()
        svc.update_memory_backend = AsyncMock(return_value=mock_backend)

        with patch_admin(True):
            with patch(
                "src.api.memory_backend.configs_router.MemoryBackendResponse"
            ) as mock_resp:
                mock_resp.model_validate.return_value = {"id": "b1"}
                result = await update_memory_config(
                    backend_id="b1",
                    update_data=MagicMock(),
                    group_context=admin_ctx(),
                    service=svc,
                )
        assert result == {"id": "b1"}


class TestDeleteMemoryConfig:
    @pytest.mark.asyncio
    async def test_raises_403_for_non_admin(self):
        from src.api.memory_backend.configs_router import delete_memory_config

        svc = AsyncMock()

        with patch_admin(False):
            with pytest.raises(ForbiddenError):
                await delete_memory_config(
                    backend_id="b1",
                    group_context=regular_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_raises_404_when_not_found(self):
        from src.api.memory_backend.configs_router import delete_memory_config

        svc = AsyncMock()
        svc.delete_memory_backend = AsyncMock(return_value=False)

        with patch_admin(True):
            with pytest.raises(NotFoundError):
                await delete_memory_config(
                    backend_id="missing",
                    group_context=admin_ctx(),
                    service=svc,
                )

    @pytest.mark.asyncio
    async def test_returns_success_when_deleted(self):
        from src.api.memory_backend.configs_router import delete_memory_config

        svc = AsyncMock()
        svc.delete_memory_backend = AsyncMock(return_value=True)

        with patch_admin(True):
            result = await delete_memory_config(
                backend_id="b1",
                group_context=admin_ctx(),
                service=svc,
            )
        assert result["success"] is True


class TestValidateMemoryConfigAdditional:
    @pytest.mark.asyncio
    async def test_non_databricks_type_is_valid(self):
        """Non-Databricks backend types pass validation without databricks checks."""
        from src.api.memory_backend.configs_router import validate_memory_config
        from src.schemas.memory_backend import MemoryBackendConfig, MemoryBackendType

        cfg = MemoryBackendConfig(backend_type=MemoryBackendType.DEFAULT)
        svc = AsyncMock()
        ctx = AdminCtx()

        result = await validate_memory_config(
            config=cfg, service=svc, group_context=ctx
        )
        assert result["valid"] is True
        assert result["errors"] == []

    @pytest.mark.asyncio
    async def test_databricks_config_missing_raises_error(self):
        from src.api.memory_backend.configs_router import validate_memory_config

        cfg = MemoryBackendConfig(backend_type=MemoryBackendType.DATABRICKS)
        svc = AsyncMock()

        result = await validate_memory_config(
            config=cfg, service=svc, group_context=AdminCtx()
        )
        assert result["valid"] is False
        assert any(
            "Databricks configuration" in e or "required" in e for e in result["errors"]
        )

    @pytest.mark.asyncio
    async def test_databricks_missing_endpoint_errors(self):
        # Updated for app-modes: use memory_index instead of short_term_index
        from src.api.memory_backend.configs_router import validate_memory_config

        cfg = MemoryBackendConfig(
            backend_type=MemoryBackendType.DATABRICKS,
            databricks_config=DatabricksMemoryConfig(
                endpoint_name="",  # empty endpoint_name triggers validation error
                memory_index="catalog.schema.unified",
                embedding_dimension=1024,
            ),
        )
        svc = AsyncMock()
        result = await validate_memory_config(
            config=cfg, service=svc, group_context=AdminCtx()
        )
        assert result["valid"] is False
