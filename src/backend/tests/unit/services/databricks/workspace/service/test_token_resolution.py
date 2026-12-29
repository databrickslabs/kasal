"""Whether a personal token is required, and threading the user's OBO token into auth."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import KasalError
from src.services.databricks.workspace.service import DatabricksService

from .support import make_service


class TestCheckPersonalTokenRequired:
    """Tests for check_personal_token_required method."""

    @pytest.mark.asyncio
    async def test_no_config(self):
        """Lines 167-171: No config returns personal_token_required=False."""
        service = make_service()
        service.repository.get_active_config = AsyncMock(return_value=None)

        result = await service.check_personal_token_required()

        assert result["personal_token_required"] is False
        assert "not configured" in result["message"]

    @pytest.mark.asyncio
    async def test_disabled_config(self):
        """Lines 174-178: Disabled config returns personal_token_required=False."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = False
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.check_personal_token_required()

        assert result["personal_token_required"] is False
        assert "disabled" in result["message"]

    @pytest.mark.asyncio
    async def test_missing_required_field(self):
        """Lines 181-188: Missing required field returns personal_token_required=True."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = True
        mock_config.warehouse_id = "wh1"
        mock_config.catalog = ""  # empty => missing
        mock_config.schema = "default"
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.check_personal_token_required()

        assert result["personal_token_required"] is True
        assert "missing catalog" in result["message"]

    @pytest.mark.asyncio
    async def test_all_fields_present(self):
        """Lines 191-194: All fields present returns personal_token_required=False."""
        service = make_service()
        mock_config = MagicMock()
        mock_config.is_enabled = True
        mock_config.warehouse_id = "wh1"
        mock_config.catalog = "main"
        mock_config.schema = "default"
        service.repository.get_active_config = AsyncMock(return_value=mock_config)

        result = await service.check_personal_token_required()

        assert result["personal_token_required"] is False
        assert "unified authentication" in result["message"]

    @pytest.mark.asyncio
    async def test_exception_raises_kasal_error(self):
        """Lines 195-197: Exception wraps into KasalError."""
        service = make_service()
        service.repository.get_active_config = AsyncMock(
            side_effect=RuntimeError("boom")
        )

        with pytest.raises(
            KasalError, match="Error checking personal token requirement"
        ):
            await service.check_personal_token_required()


class TestObOTokenThreading:
    """Regression: warehouse/catalog/schema listing must attempt OBO by passing the
    user token into get_auth_context. Previously it called get_auth_context() with
    no token, which SKIPS OBO — breaking the warehouse dropdowns in OBO-only
    deployments ("No authentication credentials available")."""

    def test_init_stores_user_token(self):
        svc = DatabricksService(session=MagicMock(), group_id="g", user_token="tok-1")
        assert svc._user_token == "tok-1"

    def test_init_user_token_defaults_none(self):
        svc = DatabricksService(session=MagicMock())
        assert svc._user_token is None

    @pytest.mark.asyncio
    async def test_resolve_passes_user_token_to_get_auth_context(self):
        svc = DatabricksService(session=MagicMock(), group_id="g", user_token="tok-abc")
        cfg = MagicMock()
        cfg.workspace_url = "https://x.cloud.databricks.com"
        svc.repository.get_active_config = AsyncMock(return_value=cfg)
        captured = {}

        async def fake_gac(user_token=None, **kw):
            captured["user_token"] = user_token
            m = MagicMock()
            m.workspace_url = "https://x.cloud.databricks.com"
            m.get_headers = MagicMock(return_value={"Authorization": "Bearer x"})
            return m

        with patch("src.utils.databricks_auth.get_auth_context", side_effect=fake_gac):
            headers, url = await svc._resolve_workspace_url_and_headers()
        assert captured["user_token"] == "tok-abc"
        assert url == "https://x.cloud.databricks.com"

    @pytest.mark.asyncio
    async def test_resolve_without_token_preserves_pat_spn_fallback(self):
        svc = DatabricksService(session=MagicMock(), group_id="g")  # no token
        cfg = MagicMock()
        cfg.workspace_url = "https://x.cloud.databricks.com"
        svc.repository.get_active_config = AsyncMock(return_value=cfg)
        captured = {}

        async def fake_gac(user_token=None, **kw):
            captured["user_token"] = user_token
            m = MagicMock()
            m.workspace_url = "https://x.cloud.databricks.com"
            m.get_headers = MagicMock(return_value={"Authorization": "Bearer x"})
            return m

        with patch("src.utils.databricks_auth.get_auth_context", side_effect=fake_gac):
            await svc._resolve_workspace_url_and_headers()
        assert captured["user_token"] is None  # OBO not forced → SPN/PAT as before
