"""get_auth_context: the group's stored PAT."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils.databricks_auth import _databricks_auth, get_auth_context

from .support import AuthContextCase, one_session


class TestGetAuthContextPat(AuthContextCase):
    """get_auth_context: the group's stored PAT."""

    @pytest.mark.asyncio
    async def test_pat_from_db_with_group_id(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        mock_api_key = MagicMock()
        mock_api_key.encrypted_value = "enc"
        mock_service = MagicMock()
        mock_service.find_by_name = AsyncMock(return_value=mock_api_key)
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_service,
                ),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext"),
                patch("src.utils.encryption_utils.EncryptionUtils") as enc,
            ):
                enc.decrypt_value.return_value = "decrypted"
                result = await get_auth_context(group_id="grp1")
            assert result.auth_method == "pat" and result.token == "decrypted"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_pat_user_context_has_group_id(self):
        """Lines 1012-1013: UserContext returns group_context with primary_group_id."""
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        mock_api_key = MagicMock()
        mock_api_key.encrypted_value = "enc"
        mock_service = MagicMock()
        mock_service.find_by_name = AsyncMock(return_value=mock_api_key)
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_group_ctx = MagicMock()
        mock_group_ctx.primary_group_id = "ctx_grp"
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_service,
                ),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch("src.utils.encryption_utils.EncryptionUtils") as enc,
            ):
                mock_uc.get_group_context.return_value = mock_group_ctx
                enc.decrypt_value.return_value = "pat_from_ctx"
                result = await get_auth_context()  # no group_id param, uses UserContext
            assert result.auth_method == "pat" and result.token == "pat_from_ctx"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_pat_found_under_non_primary_group(self):
        """A user in multiple groups whose PAT is configured under a NON-primary
        group still authenticates: get_auth_context searches ALL group_ids, not
        just primary_group_id. (Regression: PAT under 'user_dev_localhost' was
        missed because primary was 'bi-specialist'.)"""
        from src.utils.databricks_auth import invalidate_pat_cache

        invalidate_pat_cache()  # avoid stale cache bleeding from other tests
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None

        # The PAT only exists under the THIRD (non-primary) group.
        def make_service(session, group_id=None):
            svc = MagicMock()
            if group_id == "g3":
                key = MagicMock()
                key.encrypted_value = "enc"
                svc.find_by_name = AsyncMock(return_value=key)
            else:
                svc.find_by_name = AsyncMock(return_value=None)
            return svc

        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_group_ctx = MagicMock()
        mock_group_ctx.group_ids = ["g1", "g2", "g3"]
        mock_group_ctx.primary_group_id = "g1"
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    side_effect=make_service,
                ),
                patch(
                    "src.db.database_router.get_smart_db_session",
                    side_effect=lambda *a, **k: one_session(mock_session),
                ),
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch("src.utils.encryption_utils.EncryptionUtils") as enc,
            ):
                mock_uc.get_group_context.return_value = mock_group_ctx
                enc.decrypt_value.return_value = "pat_from_g3"
                result = (
                    await get_auth_context()
                )  # no group_id param → searches all groups
            assert (
                result is not None
            ), "PAT under a non-primary group should still resolve"
            assert result.auth_method == "pat" and result.token == "pat_from_g3"
        finally:
            invalidate_pat_cache()
            self._restore(s)

    @pytest.mark.asyncio
    async def test_pat_user_context_exception(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.services.settings.api_keys.ApiKeysService"),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext") as mock_uc,
            ):
                mock_uc.get_group_context.side_effect = Exception("no context")
                assert await get_auth_context() is None
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_pat_find_by_name_raises(self):
        """Lines 1038-1039: find_by_name raises for a key."""
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        mock_service = MagicMock()
        mock_service.find_by_name = AsyncMock(side_effect=Exception("db err"))
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_service,
                ),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext"),
            ):
                assert await get_auth_context(group_id="grp") is None
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_pat_no_encrypted_value(self):
        """Line 1042: keys found but none has encrypted_value."""
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        mock_api_key = MagicMock()
        mock_api_key.encrypted_value = None  # no encrypted value
        mock_service = MagicMock()
        mock_service.find_by_name = AsyncMock(return_value=mock_api_key)
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_service,
                ),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext"),
            ):
                assert await get_auth_context(group_id="grp") is None
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_pat_lookup_outer_exception(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        try:
            original_import = (
                __builtins__.__import__
                if hasattr(__builtins__, "__import__")
                else __import__
            )

            def fail_import(name, *args, **kwargs):
                if name == "src.services.settings.api_keys":
                    raise ImportError("no module")
                return original_import(name, *args, **kwargs)

            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("builtins.__import__", side_effect=fail_import),
            ):
                assert await get_auth_context(group_id="grp") is None
        finally:
            self._restore(s)
