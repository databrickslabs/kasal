"""The PAT lookup cache and the local-dev PAT."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils.databricks_auth import _databricks_auth, get_auth_context

from .support import one_session


class TestPatLookupCache:
    """The api_keys DB lookup inside get_auth_context must run at most once
    per group per TTL; 'no PAT configured' is cached too."""

    @pytest.fixture(autouse=True)
    def _clear_caches(self):
        from src.utils import databricks_auth as m

        m._OBO_VALIDATION_CACHE.clear()
        m._PAT_TOKEN_CACHE.clear()
        yield
        m._OBO_VALIDATION_CACHE.clear()
        m._PAT_TOKEN_CACHE.clear()

    def _save(self):
        return {
            k: getattr(_databricks_auth, f"_{k}")
            for k in [
                "workspace_host",
                "client_id",
                "client_secret",
                "service_token",
                "config_loaded",
            ]
        }

    def _restore(self, s):
        for k, v in s.items():
            setattr(_databricks_auth, f"_{k}", v)

    def _make_session_and_service(self, encrypted=None):
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        key = None
        if encrypted is not None:
            key = MagicMock()
            key.encrypted_value = encrypted
        svc = MagicMock()
        svc.find_by_name = AsyncMock(return_value=key)
        return mock_session, svc

    @pytest.mark.asyncio
    async def test_second_call_same_group_skips_db(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        mock_session, svc = self._make_session_and_service(encrypted="enc")
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService", return_value=svc
                ),
                patch(
                    "src.db.database_router.get_smart_db_session",
                    side_effect=lambda *a, **k: one_session(mock_session),
                ),
                patch("src.utils.encryption_utils.EncryptionUtils") as mock_enc,
            ):
                mock_enc.decrypt_value.return_value = "decrypted-pat"
                r1 = await get_auth_context(group_id="grp-cache")
                r2 = await get_auth_context(group_id="grp-cache")
            assert r1.token == "decrypted-pat" and r1.auth_method == "pat"
            assert r2.token == "decrypted-pat" and r2.auth_method == "pat"
            assert svc.find_by_name.await_count == 1  # only the first call hits the DB
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_no_pat_result_is_cached_too(self, monkeypatch):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
        monkeypatch.delenv("DATABRICKS_API_KEY", raising=False)
        mock_session, svc = self._make_session_and_service(encrypted=None)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService", return_value=svc
                ),
                patch(
                    "src.db.database_router.get_smart_db_session",
                    side_effect=lambda *a, **k: one_session(mock_session),
                ),
            ):
                r1 = await get_auth_context(group_id="grp-none")
                r2 = await get_auth_context(group_id="grp-none")
            assert r1 is None and r2 is None
            # 2 key names tried on first call only; second call is a cache hit
            assert svc.find_by_name.await_count == 2
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_invalidate_pat_cache_forces_refetch(self):
        from src.utils.databricks_auth import invalidate_pat_cache

        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        mock_session, svc = self._make_session_and_service(encrypted="enc")
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.services.settings.api_keys.ApiKeysService", return_value=svc
                ),
                patch(
                    "src.db.database_router.get_smart_db_session",
                    side_effect=lambda *a, **k: one_session(mock_session),
                ),
                patch("src.utils.encryption_utils.EncryptionUtils") as mock_enc,
            ):
                mock_enc.decrypt_value.return_value = "decrypted-pat"
                await get_auth_context(group_id="grp-inv")
                invalidate_pat_cache("grp-inv")
                await get_auth_context(group_id="grp-inv")
            assert svc.find_by_name.await_count == 2
        finally:
            self._restore(s)

    def test_invalidate_without_group_clears_all(self):
        import time as _time

        from src.utils import databricks_auth as m

        m._PAT_TOKEN_CACHE["g1"] = ("t1", _time.time() + 60)
        m._PAT_TOKEN_CACHE["g2"] = ("t2", _time.time() + 60)
        m.invalidate_pat_cache()
        assert m._PAT_TOKEN_CACHE == {}


class TestLocalDevPat:
    """A PAT in the environment is a local-dev convenience, never used in Apps.

    Inside Databricks Apps the process environment is shared by every workspace
    the server serves, so a token found there belongs to nobody in particular.
    """

    def test_env_pat_is_used_outside_apps(self, monkeypatch):
        from src.utils.databricks_auth import local_dev_pat

        monkeypatch.setenv("DATABRICKS_TOKEN", "dev-pat")
        with patch("src.utils.databricks_app.is_databricks_app", return_value=False):
            assert local_dev_pat() == "dev-pat"

    def test_env_pat_is_ignored_inside_apps(self, monkeypatch):
        from src.utils.databricks_auth import local_dev_pat

        monkeypatch.setenv("DATABRICKS_TOKEN", "leaked-pat")
        monkeypatch.setenv("DATABRICKS_API_KEY", "leaked-key")
        with patch("src.utils.databricks_app.is_databricks_app", return_value=True):
            assert local_dev_pat() is None

    @pytest.mark.asyncio
    async def test_get_auth_context_never_returns_an_env_pat_inside_apps(
        self, monkeypatch
    ):
        saved = (
            _databricks_auth._workspace_host,
            _databricks_auth._client_id,
            _databricks_auth._client_secret,
        )
        _databricks_auth._workspace_host = "https://example.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        monkeypatch.setenv("DATABRICKS_TOKEN", "leaked-pat")
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.utils.databricks_app.is_databricks_app", return_value=True),
                patch("src.utils.user_context.UserContext") as mock_uc,
            ):
                mock_uc.get_group_context.return_value = None
                result = await get_auth_context()
            assert result is None or result.token != "leaked-pat"
        finally:
            (
                _databricks_auth._workspace_host,
                _databricks_auth._client_id,
                _databricks_auth._client_secret,
            ) = saved
