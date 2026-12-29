"""LakebaseSessionFactory: construction, the workspace client, the username and token refresh."""

import asyncio
import os
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# LakebaseSessionFactory.__init__
# ---------------------------------------------------------------------------
class TestLakebaseSessionFactoryInit:
    """Tests for LakebaseSessionFactory constructor."""

    def test_default_parameters(self):
        """Test factory initializes with correct defaults."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        assert factory.instance_name == "test-instance"
        assert factory.user_token is None
        assert factory.user_email is None
        assert factory.group_id is None
        assert factory._workspace_client is None
        assert factory._engine is None
        assert factory._session_factory is None
        assert factory._token_holder == {"token": "", "refreshed_at": 0.0}
        assert factory._refresh_task is None

    def test_no_instance_name_and_no_binding_raises(self, monkeypatch):
        """There is no invented default instance (it used to be kasal-lakebase)."""
        from src.core.exceptions import LakebaseNotConfiguredError
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.delenv("KASAL_LAKEBASE_RESOURCE", raising=False)

        with pytest.raises(LakebaseNotConfiguredError):
            LakebaseSessionFactory()

    def test_no_instance_name_uses_the_apps_binding(self, monkeypatch):
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.setenv("KASAL_LAKEBASE_RESOURCE", "bound-instance")
        assert LakebaseSessionFactory().instance_name == "bound-instance"

    def test_custom_parameters(self):
        """Test factory initializes with provided arguments."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(
            instance_name="my-instance",
            user_token="tok-abc",
            user_email="user@example.com",
            group_id="group-123",
        )
        assert factory.instance_name == "my-instance"
        assert factory.user_token == "tok-abc"
        assert factory.user_email == "user@example.com"
        assert factory.group_id == "group-123"

    def test_token_holder_is_mutable_dict(self):
        """Test token holder is a fresh mutable dict on each instance."""
        from src.db.lakebase_session import LakebaseSessionFactory

        f1 = LakebaseSessionFactory("test-instance")
        f2 = LakebaseSessionFactory("test-instance")
        assert f1._token_holder is not f2._token_holder


# ---------------------------------------------------------------------------
# LakebaseSessionFactory._get_workspace_client
# ---------------------------------------------------------------------------
class TestGetWorkspaceClient:
    """Tests for _get_workspace_client caching and error handling."""

    @pytest.mark.asyncio
    async def test_creates_client_on_first_call(self):
        """Test that a workspace client is created via get_workspace_client with user_token=None (PAT only)."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(user_token="tok-123")
        mock_client = MagicMock()

        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ) as mock_get:
            result = await factory._get_workspace_client()
            assert result is mock_client
            # OBO is never used — always passes user_token=None
            mock_get.assert_awaited_once_with(user_token=None, group_id=None)

    @pytest.mark.asyncio
    async def test_returns_cached_client_on_subsequent_calls(self):
        """Test that the same client is returned without calling get_workspace_client again."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_client = MagicMock()

        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ) as mock_get:
            first = await factory._get_workspace_client()
            second = await factory._get_workspace_client()
            assert first is second
            # Only one actual call to the underlying function
            assert mock_get.await_count == 1

    @pytest.mark.asyncio
    async def test_raises_when_client_is_none(self):
        """Test ValueError when get_workspace_client returns None."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=None,
        ) as mock_get:
            with pytest.raises(ValueError, match="Failed to create workspace client"):
                await factory._get_workspace_client()
            mock_get.assert_awaited_once_with(user_token=None, group_id=None)

    @pytest.mark.asyncio
    async def test_raises_on_exception(self):
        """Test that exceptions from get_workspace_client propagate."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            side_effect=RuntimeError("connection failed"),
        ) as mock_get:
            with pytest.raises(RuntimeError, match="connection failed"):
                await factory._get_workspace_client()
            mock_get.assert_awaited_once_with(user_token=None, group_id=None)

    @pytest.mark.asyncio
    async def test_uses_spn_oauth_when_env_vars_set(self):
        """Test that SPN OAuth is preferred when all env vars are present."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        env = {
            "DATABRICKS_CLIENT_ID": "test-client-id",
            "DATABRICKS_CLIENT_SECRET": "test-secret",
            "DATABRICKS_HOST": "https://example.com",
        }
        mock_ws = MagicMock()

        with (
            patch.dict(os.environ, env, clear=False),
            patch(
                "src.db.lakebase_credentials.WorkspaceClient", return_value=mock_ws
            ) as mock_cls,
        ):
            result = await factory._get_workspace_client()

            assert result is mock_ws
            assert factory._workspace_client is mock_ws
            mock_cls.assert_called_once_with(
                host="https://example.com",
                client_id="test-client-id",
                client_secret="test-secret",
                auth_type="oauth-m2m",
            )

    @pytest.mark.asyncio
    async def test_spn_survives_concurrent_env_strip_via_cache(self):
        """The deployed bug: another crew thread's _clean_environment() pops
        DATABRICKS_CLIENT_ID/SECRET/HOST from os.environ while the knowledge
        search creates its Lakebase client. With the env STRIPPED, the cached
        SPN creds (captured on a prior present read) must still drive the SPN
        path — not fall through to the failing PAT branch."""
        import src.db.lakebase_credentials as _creds
        from src.db.lakebase_session import LakebaseSessionFactory

        # 1) A prior call with creds present populates the cache.
        present = {
            "DATABRICKS_CLIENT_ID": "cid",
            "DATABRICKS_CLIENT_SECRET": "secret",
            "DATABRICKS_HOST": "https://ws.example.com",
        }
        with patch.dict(os.environ, present, clear=False):
            _creds.resolve_spn_creds()
        assert _creds._SPN_CREDS_CACHE.get("client_id") == "cid"

        # 2) Now the env is stripped (concurrent _clean_environment window).
        for v in (
            "DATABRICKS_CLIENT_ID",
            "DATABRICKS_CLIENT_SECRET",
            "DATABRICKS_HOST",
        ):
            os.environ.pop(v, None)

        factory = LakebaseSessionFactory("test-instance")
        mock_ws = MagicMock()
        with patch(
            "src.db.lakebase_credentials.WorkspaceClient", return_value=mock_ws
        ) as mock_cls:
            result = await factory._get_workspace_client()

        # SPN path still taken using the CACHED creds — no PAT fallback, no ValueError.
        assert result is mock_ws
        mock_cls.assert_called_once_with(
            host="https://ws.example.com",
            client_id="cid",
            client_secret="secret",
            auth_type="oauth-m2m",
        )

    @pytest.mark.asyncio
    async def test_spn_oauth_is_cached(self):
        """Test that SPN workspace client is cached on subsequent calls."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        env = {
            "DATABRICKS_CLIENT_ID": "test-client-id",
            "DATABRICKS_CLIENT_SECRET": "test-secret",
            "DATABRICKS_HOST": "https://example.com",
        }
        mock_ws = MagicMock()

        with (
            patch.dict(os.environ, env, clear=False),
            patch(
                "src.db.lakebase_credentials.WorkspaceClient", return_value=mock_ws
            ) as mock_cls,
        ):
            first = await factory._get_workspace_client()
            second = await factory._get_workspace_client()

            assert first is second
            mock_cls.assert_called_once()

    @pytest.mark.asyncio
    async def test_falls_back_to_pat_when_spn_env_incomplete(self):
        """Test fallback to PAT when SPN env vars are incomplete (OBO never used)."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(user_token="tok-abc")
        mock_client = MagicMock()

        # Only CLIENT_ID set, no SECRET — should fall back to PAT
        with (
            patch.dict(os.environ, {"DATABRICKS_CLIENT_ID": "id"}, clear=True),
            patch(
                "src.utils.databricks_auth.get_workspace_client",
                new_callable=AsyncMock,
                return_value=mock_client,
            ) as mock_get,
        ):
            result = await factory._get_workspace_client()
            assert result is mock_client
            # OBO is never used — always passes user_token=None
            mock_get.assert_awaited_once_with(user_token=None, group_id=None)


class TestWorkspaceClientAuthType:
    """The service-principal workspace client keeps PAT env vars and names its auth type."""

    @pytest.mark.asyncio
    async def test_spn_oauth_keeps_pat_env_vars_and_names_its_auth_type(
        self, monkeypatch
    ):
        """Line 87: PAT env vars are stripped (popped) while creating SPN client."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        monkeypatch.setenv("DATABRICKS_CLIENT_ID", "cid")
        monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "secret")
        monkeypatch.setenv("DATABRICKS_HOST", "https://example.com")
        monkeypatch.setenv("DATABRICKS_TOKEN", "pat-token")
        monkeypatch.setenv("DATABRICKS_API_KEY", "api-key")

        captured = {}

        def fake_ws(**kwargs):
            # The client names its own auth_type, so the PAT vars STAY for
            # every other thread (popping them raced — issue #8).
            captured["DATABRICKS_TOKEN"] = os.environ.get("DATABRICKS_TOKEN")
            captured["DATABRICKS_API_KEY"] = os.environ.get("DATABRICKS_API_KEY")
            captured["auth_type"] = kwargs.get("auth_type")
            return MagicMock()

        with patch("src.db.lakebase_credentials.WorkspaceClient", side_effect=fake_ws):
            await factory._get_workspace_client()

        # They were popped during construction
        assert captured["DATABRICKS_TOKEN"] == "pat-token"
        assert captured["DATABRICKS_API_KEY"] == "api-key"
        assert captured["auth_type"] == "oauth-m2m"
        # And restored afterwards
        assert os.environ.get("DATABRICKS_TOKEN") == "pat-token"
        assert os.environ.get("DATABRICKS_API_KEY") == "api-key"


# ---------------------------------------------------------------------------
# LakebaseSessionFactory._get_username
# ---------------------------------------------------------------------------
class TestGetUsername:
    """Tests for _get_username priority chain."""

    @pytest.mark.asyncio
    async def test_uses_databricks_client_id_first(self, monkeypatch):
        """Test DATABRICKS_CLIENT_ID env var has highest priority."""
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.setenv("DATABRICKS_CLIENT_ID", "spn-client-id-abc")
        factory = LakebaseSessionFactory(user_email="user@example.com")

        result = await factory._get_username()
        assert result == "spn-client-id-abc"

    @pytest.mark.asyncio
    async def test_uses_user_email_when_no_client_id(self, monkeypatch):
        """Test user_email is used when DATABRICKS_CLIENT_ID is not set."""
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
        factory = LakebaseSessionFactory(user_email="dev@example.com")

        result = await factory._get_username()
        assert result == "dev@example.com"

    @pytest.mark.asyncio
    async def test_uses_workspace_current_user_as_fallback(self, monkeypatch):
        """Test fallback to workspace client current_user.me()."""
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
        factory = LakebaseSessionFactory("test-instance")  # no user_email

        mock_user = MagicMock()
        mock_user.user_name = "workspace-user@example.com"

        mock_client = MagicMock()
        mock_client.current_user.me.return_value = mock_user

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            result = await factory._get_username()
            assert result == "workspace-user@example.com"

    @pytest.mark.asyncio
    async def test_raises_when_no_username_available(self, monkeypatch):
        """Test ValueError when no username source is available."""
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
        factory = LakebaseSessionFactory("test-instance")

        mock_client = MagicMock()
        mock_client.current_user.me.side_effect = Exception("no user")

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            with pytest.raises(ValueError, match="Cannot determine PG username"):
                await factory._get_username()

    @pytest.mark.asyncio
    async def test_raises_when_current_user_has_no_username(self, monkeypatch):
        """Test ValueError when current_user exists but user_name is empty."""
        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
        factory = LakebaseSessionFactory("test-instance")

        mock_user = MagicMock()
        mock_user.user_name = ""  # empty

        mock_client = MagicMock()
        mock_client.current_user.me.return_value = mock_user

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            with pytest.raises(ValueError, match="Cannot determine PG username"):
                await factory._get_username()


# ---------------------------------------------------------------------------
# LakebaseSessionFactory._refresh_token
# ---------------------------------------------------------------------------
class TestRefreshToken:
    """Tests for _refresh_token credential generation."""

    @pytest.mark.asyncio
    async def test_generates_credential_and_stores_token(self):
        """Test that _refresh_token calls generate_database_credential and stores result."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(instance_name="test-instance")
        mock_cred = MagicMock()
        mock_cred.token = "fresh-token-xyz"

        mock_client = MagicMock()
        mock_client.database.generate_database_credential.return_value = mock_cred

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            before_time = time.time()
            result = await factory._refresh_token()
            after_time = time.time()

        assert result == "fresh-token-xyz"
        assert factory._token_holder["token"] == "fresh-token-xyz"
        assert before_time <= factory._token_holder["refreshed_at"] <= after_time

        # Verify the call was made with the correct instance name
        call_kwargs = mock_client.database.generate_database_credential.call_args
        assert call_kwargs.kwargs["instance_names"] == ["test-instance"]


# ---------------------------------------------------------------------------
# LakebaseSessionFactory._schedule_token_refresh
# ---------------------------------------------------------------------------
class TestScheduleTokenRefresh:
    """Tests for the background token refresh task."""

    @pytest.mark.asyncio
    async def test_refresh_loop_cancellation(self):
        """Test that the refresh loop respects cancellation."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        with patch.object(
            factory, "_refresh_token", new_callable=AsyncMock
        ) as mock_refresh:
            # Patch sleep to immediately raise CancelledError
            with patch(
                "src.db.lakebase_session.asyncio.sleep",
                side_effect=asyncio.CancelledError,
            ):
                await factory._schedule_token_refresh()

            # _refresh_token should not have been called because sleep raises first
            mock_refresh.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_refresh_loop_handles_errors_gracefully(self):
        """Test that the refresh loop retries on errors and stops on cancel."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        call_count = 0

        async def controlled_sleep(seconds):
            nonlocal call_count
            call_count += 1
            if call_count >= 3:
                raise asyncio.CancelledError
            # Don't actually sleep

        with patch.object(
            factory,
            "_refresh_token",
            new_callable=AsyncMock,
            side_effect=RuntimeError("network error"),
        ):
            with patch(
                "src.db.lakebase_session.asyncio.sleep", side_effect=controlled_sleep
            ):
                await factory._schedule_token_refresh()

        # Should have gone through the error path and retry sleep
        assert call_count >= 2


class TestLazyTokenRefresh:
    """PERF-013: with the engine long-lived (stable bridge loop), NullPool mode
    must refresh the credential lazily once per window — not per operation."""

    def _factory_with_session(self):
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_sf = MagicMock()
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_sf.return_value = mock_ctx
        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        return factory

    @pytest.mark.asyncio
    async def test_stale_token_triggers_lazy_refresh_in_nullpool_mode(self):
        factory = self._factory_with_session()
        factory._engine_loop_id = id(asyncio.get_running_loop())
        factory._refresh_task = None  # NullPool mode: no background refresher
        factory._token_holder["refreshed_at"] = 0.0  # ancient
        with patch.object(
            factory, "_refresh_token", new_callable=AsyncMock
        ) as mock_refresh:
            async with factory.get_session():
                pass
        mock_refresh.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_fresh_token_skips_refresh(self):
        import time as _time

        factory = self._factory_with_session()
        factory._engine_loop_id = id(asyncio.get_running_loop())
        factory._refresh_task = None
        factory._token_holder["refreshed_at"] = _time.time()  # just refreshed
        with patch.object(
            factory, "_refresh_token", new_callable=AsyncMock
        ) as mock_refresh:
            async with factory.get_session():
                pass
        mock_refresh.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_stale_token_refreshes_even_with_background_task(self):
        """Backstop: a stale token means the background refresher stopped
        running (e.g. its loop went away), so lazy refresh must still fire."""
        factory = self._factory_with_session()
        factory._engine_loop_id = id(asyncio.get_running_loop())
        factory._refresh_task = MagicMock()  # task exists but token aged out anyway
        factory._token_holder["refreshed_at"] = 0.0
        with patch.object(
            factory, "_refresh_token", new_callable=AsyncMock
        ) as mock_refresh:
            async with factory.get_session():
                pass
        mock_refresh.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_fresh_token_with_background_task_skips_refresh(self):
        import time as _time

        factory = self._factory_with_session()
        factory._engine_loop_id = id(asyncio.get_running_loop())
        factory._refresh_task = MagicMock()
        factory._token_holder["refreshed_at"] = _time.time()
        with patch.object(
            factory, "_refresh_token", new_callable=AsyncMock
        ) as mock_refresh:
            async with factory.get_session():
                pass
        mock_refresh.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_lazy_refresh_failure_does_not_block_session(self):
        factory = self._factory_with_session()
        factory._engine_loop_id = id(asyncio.get_running_loop())
        factory._refresh_task = None
        factory._token_holder["refreshed_at"] = 0.0
        with patch.object(
            factory,
            "_refresh_token",
            new_callable=AsyncMock,
            side_effect=Exception("control plane down"),
        ):
            async with factory.get_session() as session:
                assert session is not None  # old token may still be valid; proceed

    def test_is_token_stale_boundary(self):
        import time as _time

        from src.db.lakebase_session import (
            TOKEN_REFRESH_INTERVAL_SECONDS,
            LakebaseSessionFactory,
        )

        factory = LakebaseSessionFactory("test-instance")
        factory._token_holder["refreshed_at"] = (
            _time.time() - TOKEN_REFRESH_INTERVAL_SECONDS - 1
        )
        assert factory._is_token_stale() is True
        factory._token_holder["refreshed_at"] = _time.time()
        assert factory._is_token_stale() is False


# ---------------------------------------------------------------------------
# Module-level constants and exports
# ---------------------------------------------------------------------------
class TestModuleLevelConstants:
    """Tests for module-level constants and exports."""

    def test_token_refresh_interval_is_50_minutes(self):
        """Test TOKEN_REFRESH_INTERVAL_SECONDS is 50 minutes in seconds."""
        from src.db.lakebase_session import TOKEN_REFRESH_INTERVAL_SECONDS

        assert TOKEN_REFRESH_INTERVAL_SECONDS == 50 * 60
        assert TOKEN_REFRESH_INTERVAL_SECONDS == 3000

    def test_module_exports_expected_symbols(self):
        """Test that the module exports the expected public symbols."""
        import src.db.lakebase_session as mod

        assert hasattr(mod, "LakebaseSessionFactory")
        assert hasattr(mod, "get_lakebase_session")
        assert hasattr(mod, "dispose_lakebase_factory")
        assert hasattr(mod, "TOKEN_REFRESH_INTERVAL_SECONDS")

    def test_global_factory_initially_none(self):
        """Test the module declares the global factory variable."""
        import src.db.lakebase_session as mod

        # The variable exists (may or may not be None depending on test ordering,
        # but the attribute must exist).
        assert hasattr(mod, "_lakebase_factory")
