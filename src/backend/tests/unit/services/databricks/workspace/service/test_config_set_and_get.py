"""DatabricksService construction, set_databricks_config and get_databricks_config."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import KasalError
from src.schemas.databricks_config import DatabricksConfigResponse
from src.services.databricks.workspace.service import DatabricksService

from .support import make_config_input, make_full_config_mock, make_service


class TestInit:
    """Tests for DatabricksService constructor and properties."""

    def test_init_sets_session_and_group_id(self):
        """Lines 28-32: init stores session, repository and group_id."""
        mock_session = MagicMock()
        with patch(
            "src.services.databricks.workspace.service.DatabricksConfigRepository"
        ) as MockRepo:
            MockRepo.return_value = AsyncMock()
            service = DatabricksService(session=mock_session, group_id="grp-123")

        assert service.session is mock_session
        assert service.group_id == "grp-123"

    def test_init_default_group_id_is_none(self):
        """group_id defaults to None when not provided."""
        with patch(
            "src.services.databricks.workspace.service.DatabricksConfigRepository"
        ) as MockRepo:
            MockRepo.return_value = AsyncMock()
            service = DatabricksService(session=MagicMock())

        assert service.group_id is None


class TestSetDatabricksConfig:
    """Tests for set_databricks_config method."""

    @pytest.fixture(autouse=True)
    def _credentialed_host(self):
        # The stored URL is validated against the credentialed workspace (N1).
        with patch(
            "src.services.databricks.workspace.host_guard.credentialed_workspace_host",
            AsyncMock(return_value="https://example.com"),
        ):
            yield

    @pytest.mark.asyncio
    async def test_set_config_success_enabled(self):
        """Lines 54-109: Successful config creation with enabled=True."""
        service = make_service(group_id="grp-1")
        config_in = make_config_input(enabled=True)
        new_config = make_full_config_mock()
        service.repository.create_config = AsyncMock(return_value=new_config)

        result = await service.set_databricks_config(
            config_in, created_by_email="user@example.com"
        )

        assert result["status"] == "success"
        assert "enabled" in result["message"]
        assert isinstance(result["config"], DatabricksConfigResponse)
        assert result["config"].workspace_url == "https://example.com"
        assert result["config"].mlflow_enabled is True
        assert result["config"].evaluation_enabled is True
        assert result["config"].volume_enabled is True
        assert result["config"].knowledge_volume_enabled is True

    @pytest.mark.asyncio
    async def test_set_config_success_disabled(self):
        """Message says 'disabled' when config_in.enabled is False."""
        service = make_service()
        config_in = make_config_input(enabled=False)
        new_config = make_full_config_mock()
        service.repository.create_config = AsyncMock(return_value=new_config)

        result = await service.set_databricks_config(config_in)

        assert result["status"] == "success"
        assert "disabled" in result["message"]

    @pytest.mark.asyncio
    async def test_set_config_uses_getattr_defaults(self):
        """Lines 63-66: When config_in lacks optional attrs, getattr defaults are used."""
        service = make_service()
        config_in = MagicMock(spec=[])
        config_in.workspace_url = "https://example.com"
        config_in.warehouse_id = "wh1"
        config_in.catalog = "main"
        config_in.db_schema = "default"
        config_in.enabled = True
        config_in.volume_enabled = False
        config_in.volume_path = None
        config_in.volume_file_format = "json"
        config_in.volume_create_date_dirs = True
        config_in.knowledge_volume_enabled = False
        config_in.knowledge_volume_path = None
        config_in.knowledge_chunk_size = 1000
        config_in.knowledge_chunk_overlap = 200
        # Intentionally do NOT add mlflow_enabled, mlflow_experiment_name,
        # evaluation_enabled, evaluation_judge_model so getattr falls back

        new_config = make_full_config_mock()
        service.repository.create_config = AsyncMock(return_value=new_config)

        await service.set_databricks_config(config_in)

        # Verify create_config was called with the correct data
        call_args = service.repository.create_config.call_args[0][0]
        assert call_args["mlflow_enabled"] is False  # getattr default
        assert call_args["mlflow_experiment_name"] == "kasal-crew-execution-traces"
        assert call_args["evaluation_enabled"] is False
        assert call_args["evaluation_judge_model"] is None

    @pytest.mark.asyncio
    async def test_set_config_new_config_missing_hasattr(self):
        """Lines 94-107: When new_config lacks optional attrs, hasattr returns False."""
        service = make_service()
        config_in = make_config_input(enabled=True)

        # Create a config object where hasattr returns False for optional fields
        new_config = MagicMock(
            spec=["workspace_url", "warehouse_id", "catalog", "schema", "is_enabled"]
        )
        new_config.workspace_url = "https://example.com"
        new_config.warehouse_id = "wh1"
        new_config.catalog = "main"
        new_config.schema = "default"
        new_config.is_enabled = True
        service.repository.create_config = AsyncMock(return_value=new_config)

        result = await service.set_databricks_config(config_in)

        assert result["status"] == "success"
        cfg_resp = result["config"]
        assert cfg_resp.mlflow_enabled is False
        assert cfg_resp.mlflow_experiment_name == "kasal-crew-execution-traces"
        assert cfg_resp.evaluation_enabled is False
        assert cfg_resp.evaluation_judge_model is None
        assert cfg_resp.volume_enabled is False
        assert cfg_resp.volume_path is None
        assert cfg_resp.volume_file_format == "json"
        assert cfg_resp.volume_create_date_dirs is True
        assert cfg_resp.knowledge_volume_enabled is False
        assert cfg_resp.knowledge_volume_path is None
        assert cfg_resp.knowledge_chunk_size == 1000
        assert cfg_resp.knowledge_chunk_overlap == 200

    @pytest.mark.asyncio
    async def test_set_config_exception_raises_kasal_error(self):
        """Lines 110-112: Generic exception wraps into KasalError."""
        service = make_service()
        config_in = make_config_input()
        service.repository.create_config = AsyncMock(
            side_effect=RuntimeError("db failed")
        )

        with pytest.raises(KasalError, match="Error setting Databricks configuration"):
            await service.set_databricks_config(config_in)


class TestGetDatabricksConfig:
    """Tests for get_databricks_config method."""

    @pytest.mark.asyncio
    async def test_get_config_returns_config(self):
        """Lines 121-150: Returns DatabricksConfigResponse when config exists."""
        service = make_service(group_id="grp-1")
        mock_config = make_full_config_mock()
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.get_databricks_config()

        assert isinstance(result, DatabricksConfigResponse)
        assert result.workspace_url == "https://example.com"
        assert result.mlflow_enabled is True
        assert result.volume_enabled is True
        service.repository.get_active_config.assert_awaited_once_with(group_id="grp-1")

    @pytest.mark.asyncio
    async def test_get_config_returns_none_when_no_config(self):
        """Line 125: Returns None when no active config found."""
        service = make_service(group_id="grp-1")
        service.repository.get_active_config = AsyncMock(return_value=None)

        result = await service.get_databricks_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_get_config_reraises_kasal_error(self):
        """Line 152: KasalError is re-raised without wrapping."""
        service = make_service()
        service.repository.get_active_config = AsyncMock(
            side_effect=KasalError(detail="original error")
        )

        with pytest.raises(KasalError, match="original error"):
            await service.get_databricks_config()

    @pytest.mark.asyncio
    async def test_get_config_wraps_generic_exception(self):
        """Lines 153-155: Non-KasalError exceptions are wrapped."""
        service = make_service()
        service.repository.get_active_config = AsyncMock(
            side_effect=ValueError("unexpected")
        )

        with pytest.raises(KasalError, match="Error getting Databricks configuration"):
            await service.get_databricks_config()

    @pytest.mark.asyncio
    async def test_get_config_hasattr_defaults(self):
        """Config missing optional attrs falls back to defaults via hasattr."""
        service = make_service()
        mock_config = MagicMock(
            spec=["workspace_url", "warehouse_id", "catalog", "schema", "is_enabled"]
        )
        mock_config.workspace_url = "https://example.com"
        mock_config.warehouse_id = "wh1"
        mock_config.catalog = "main"
        mock_config.schema = "default"
        mock_config.is_enabled = True
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.get_databricks_config()

        assert isinstance(result, DatabricksConfigResponse)
        assert result.mlflow_enabled is False
        assert result.volume_enabled is False
        assert result.knowledge_volume_enabled is False
