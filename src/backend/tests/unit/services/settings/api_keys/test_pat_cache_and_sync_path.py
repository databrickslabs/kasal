"""ApiKeysService: PAT-cache invalidation on writes and the synchronous lookup path."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.api_key import ApiKeyCreate, ApiKeyUpdate
from src.services.settings.api_keys import ApiKeysService

from .support import build_service, make_api_key


class TestPatCacheInvalidationHooks:
    """Key mutations must drop the get_auth_context PAT cache for the group,
    otherwise a rotated DATABRICKS_TOKEN keeps serving stale auth for a TTL."""

    @pytest.mark.asyncio
    async def test_create_invalidates_pat_cache(self):
        service, repo = build_service(group_id="grp_pat")
        repo.create = AsyncMock(return_value=make_api_key())
        data = ApiKeyCreate(name="DATABRICKS_TOKEN", value="dapi-new", description="")

        with (
            patch("src.services.settings.api_keys.EncryptionUtils"),
            patch("src.utils.databricks_auth.invalidate_pat_cache") as mock_inv,
        ):
            await service.create_api_key(data)

        mock_inv.assert_called_once_with("grp_pat")

    @pytest.mark.asyncio
    async def test_update_invalidates_pat_cache(self):
        service, repo = build_service(group_id="grp_pat")
        service.find_by_name = AsyncMock(return_value=make_api_key())
        repo.update = AsyncMock(return_value=make_api_key())
        data = ApiKeyUpdate(value="dapi-rotated")

        with (
            patch("src.services.settings.api_keys.EncryptionUtils"),
            patch("src.utils.databricks_auth.invalidate_pat_cache") as mock_inv,
        ):
            await service.update_api_key("DATABRICKS_TOKEN", data)

        mock_inv.assert_called_once_with("grp_pat")

    @pytest.mark.asyncio
    async def test_delete_invalidates_pat_cache(self):
        service, repo = build_service(group_id="grp_pat")
        service.find_by_name = AsyncMock(return_value=make_api_key())
        repo.delete = AsyncMock(return_value=True)

        with patch("src.utils.databricks_auth.invalidate_pat_cache") as mock_inv:
            assert await service.delete_api_key("DATABRICKS_TOKEN") is True

        mock_inv.assert_called_once_with("grp_pat")

    @pytest.mark.asyncio
    async def test_failed_delete_does_not_invalidate(self):
        service, repo = build_service(group_id="grp_pat")
        service.find_by_name = AsyncMock(return_value=None)

        with patch("src.utils.databricks_auth.invalidate_pat_cache") as mock_inv:
            assert await service.delete_api_key("MISSING") is False

        mock_inv.assert_not_called()

    @pytest.mark.asyncio
    async def test_invalidation_error_does_not_break_mutation(self):
        service, repo = build_service(group_id="grp_pat")
        repo.create = AsyncMock(return_value=make_api_key())
        data = ApiKeyCreate(name="DATABRICKS_TOKEN", value="dapi-x", description="")

        with (
            patch("src.services.settings.api_keys.EncryptionUtils"),
            patch(
                "src.utils.databricks_auth.invalidate_pat_cache",
                side_effect=Exception("boom"),
            ),
        ):
            result = await service.create_api_key(data)  # must not raise

        assert result is not None


class TestTheSyncPathIsWiredUp:
    """``__init__`` must keep the session it was given.

    It used to hardcode ``self.session = None`` ("for compatibility with older
    code"), which silently disabled every ``*_sync`` helper: ``find_by_name_sync``
    guards on ``isinstance(self.session, Session)``, so with None it ALWAYS raised
    TypeError, so a key that WAS configured simply read as absent on the sync
    path.

    The tests above could not catch it: they replace ``ApiKeysService`` with a mock,
    so the real ``__init__`` never runs. These use the real one.
    """

    def test_a_sync_session_is_kept(self):
        from sqlalchemy.orm import Session

        service = ApiKeysService(MagicMock(spec=Session), group_id="g1")
        assert service.session is not None, "the session was discarded again"
        assert service.is_async is False

    def test_an_async_session_still_reports_async(self):
        from sqlalchemy.ext.asyncio import AsyncSession

        service = ApiKeysService(MagicMock(spec=AsyncSession), group_id="g1")
        assert service.is_async is True

    def test_find_by_name_sync_no_longer_always_raises(self):
        """THE bug: this raised TypeError for every caller, on every key."""
        from sqlalchemy.orm import Session

        service = ApiKeysService(MagicMock(spec=Session), group_id="g1")
        service.repository = MagicMock()
        service.repository.find_by_name_sync.return_value = "the-row"

        assert service.find_by_name_sync("OPENAI_API_KEY") == "the-row"
        service.repository.find_by_name_sync.assert_called_once_with(
            "OPENAI_API_KEY", group_id="g1"
        )

    def test_group_scoping_is_still_enforced_on_the_sync_path(self):
        """Re-enabling the path must not re-open a cross-tenant read."""
        from sqlalchemy.orm import Session

        service = ApiKeysService(MagicMock(spec=Session), group_id=None)
        with pytest.raises(ValueError, match="SECURITY"):
            service.find_by_name_sync("OPENAI_API_KEY")
