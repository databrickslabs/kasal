"""get_smart_db_session: the regular-database and Lakebase paths."""

from contextvars import Token
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_async_ctx


class TestGetSmartDbSessionRegularPath:
    """Tests for get_smart_db_session when Lakebase is disabled."""

    @pytest.mark.asyncio
    async def test_yields_regular_session_when_lakebase_disabled(self):
        """When Lakebase is disabled, yield a regular DB session."""
        mock_session = AsyncMock()

        mock_factory = MagicMock(return_value=make_async_ctx(mock_session))

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch("src.db.database_router.async_session_factory", mock_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()

            assert session is mock_session
            mock_request_session.set.assert_called_once_with(mock_session)

            # Finish the generator (simulates successful request)
            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

            mock_session.commit.assert_awaited_once()
            mock_request_session.reset.assert_called_once_with(mock_token)
            mock_session.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_regular_session_rollbacks_on_exception(self):
        """When the request handler raises, regular session is rolled back."""
        mock_session = AsyncMock()

        mock_factory = MagicMock(return_value=make_async_ctx(mock_session))

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch("src.db.database_router.async_session_factory", mock_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()

            assert session is mock_session

            # Simulate the request handler raising an exception
            with pytest.raises(ValueError, match="handler error"):
                await gen.athrow(ValueError("handler error"))

            mock_session.rollback.assert_awaited_once()
            mock_session.commit.assert_not_awaited()
            mock_session.close.assert_awaited_once()
            mock_request_session.reset.assert_called_once_with(mock_token)

    @pytest.mark.asyncio
    async def test_commit_no_active_connection_propagates(self):
        """A failed commit must not turn a mutation into a successful response."""
        mock_session = AsyncMock()
        mock_session.commit.side_effect = Exception(
            "(sqlite3.OperationalError) no active connection"
        )

        mock_factory = MagicMock(return_value=make_async_ctx(mock_session))

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch("src.db.database_router.async_session_factory", mock_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            await gen.__anext__()

            # Failed commits propagate even when the connection was disposed
            with pytest.raises(Exception, match="no active connection"):
                await gen.__anext__()

            # Cleanup is attempted without hiding the failed commit
            mock_session.rollback.assert_awaited_once()
            mock_session.close.assert_awaited_once()
            mock_request_session.reset.assert_called_once_with(mock_token)

    @pytest.mark.asyncio
    async def test_request_session_context_var_is_set_and_reset(self):
        """The _request_session context var is set before yield and reset after."""
        mock_session = AsyncMock()

        mock_factory = MagicMock(return_value=make_async_ctx(mock_session))

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch("src.db.database_router.async_session_factory", mock_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            await gen.__anext__()

            # At this point, set should have been called but reset should not
            mock_request_session.set.assert_called_once_with(mock_session)
            mock_request_session.reset.assert_not_called()

            # Finish the generator
            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

            # Now reset should have been called
            mock_request_session.reset.assert_called_once_with(mock_token)

    @pytest.mark.asyncio
    async def test_reset_value_error_is_suppressed(self):
        """If _request_session.reset raises ValueError, it is silently suppressed."""
        mock_session = AsyncMock()

        mock_factory = MagicMock(return_value=make_async_ctx(mock_session))

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token
        mock_request_session.reset.side_effect = ValueError("wrong context")

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch("src.db.database_router.async_session_factory", mock_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            await gen.__anext__()

            # Should not raise even though reset raises ValueError
            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()


class TestGetSmartDbSessionLakebasePath:
    """Tests for get_smart_db_session when Lakebase is enabled and succeeds."""

    @pytest.mark.asyncio
    async def test_yields_lakebase_session_when_enabled(self):
        """When Lakebase is enabled and connection succeeds, yield a Lakebase session."""
        lakebase_session = AsyncMock()

        lakebase_config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
            "instance_name": "test-instance",
        }

        mock_auth = MagicMock()
        mock_auth.token = "fake-token"
        mock_auth.user_identity = "user@example.com"
        mock_auth.auth_method = "obo"

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_config,
            ),
            patch(
                "src.db.database_router.get_lakebase_session",
                return_value=make_async_ctx(lakebase_session),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()

            assert session is lakebase_session
            mock_request_session.set.assert_called_once_with(lakebase_session)

            # Finish the generator
            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

            mock_request_session.reset.assert_called_once_with(mock_token)

    @pytest.mark.asyncio
    async def test_uses_env_var_instance_name_when_config_has_none(self):
        """When config has no instance_name, fall back to the Apps binding."""
        lakebase_session = AsyncMock()

        lakebase_config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
            # No instance_name key
        }

        mock_auth = MagicMock()
        mock_auth.token = "fake-token"
        mock_auth.user_identity = "user@example.com"
        mock_auth.auth_method = "obo"

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        mock_get_lakebase_session = MagicMock(
            return_value=make_async_ctx(lakebase_session)
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_config,
            ),
            patch(
                "src.db.database_router.get_lakebase_session",
                mock_get_lakebase_session,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.engine_state._request_session", mock_request_session),
            patch.dict("os.environ", {"KASAL_LAKEBASE_RESOURCE": "env-instance"}),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()
            assert session is lakebase_session

            # Verify the instance_name passed to get_lakebase_session
            mock_get_lakebase_session.assert_called_once_with(
                "env-instance", "fake-token", "user@example.com"
            )

            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

    @pytest.mark.asyncio
    async def test_auth_failure_still_attempts_lakebase(self):
        """When get_auth_context raises, user_token/email are None but Lakebase still tried."""
        lakebase_session = AsyncMock()

        lakebase_config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
            "instance_name": "test-instance",
        }

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        mock_get_lakebase_session = MagicMock(
            return_value=make_async_ctx(lakebase_session)
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_config,
            ),
            patch(
                "src.db.database_router.get_lakebase_session",
                mock_get_lakebase_session,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                side_effect=Exception("Auth unavailable"),
            ),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()
            assert session is lakebase_session

            # user_token and user_email should be None
            mock_get_lakebase_session.assert_called_once_with(
                "test-instance", None, None
            )

            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

    @pytest.mark.asyncio
    async def test_auth_returns_none_user_token_and_email_are_none(self):
        """When get_auth_context returns None, user_token/email remain None."""
        lakebase_session = AsyncMock()

        lakebase_config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
            "instance_name": "test-instance",
        }

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        mock_get_lakebase_session = MagicMock(
            return_value=make_async_ctx(lakebase_session)
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=lakebase_config,
            ),
            patch(
                "src.db.database_router.get_lakebase_session",
                mock_get_lakebase_session,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.db.engine_state._request_session", mock_request_session),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()
            assert session is lakebase_session

            # user_token and user_email should be None
            mock_get_lakebase_session.assert_called_once_with(
                "test-instance", None, None
            )

            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()


class TestGetSmartDbSessionConfigNoneAfterEnabled:
    """Edge case: is_lakebase_enabled returns True but get_lakebase_config_from_db returns None."""

    @pytest.mark.asyncio
    async def test_uses_default_instance_name_when_config_is_none(self):
        """When config is None after Lakebase enabled, the Apps binding names it."""
        lakebase_session = AsyncMock()

        mock_auth = MagicMock()
        mock_auth.token = "fake-token"
        mock_auth.user_identity = "user@example.com"
        mock_auth.auth_method = "obo"

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        mock_get_lakebase_session = MagicMock(
            return_value=make_async_ctx(lakebase_session)
        )

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "src.db.database_router.get_lakebase_session",
                mock_get_lakebase_session,
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.engine_state._request_session", mock_request_session),
            patch.dict("os.environ", {"KASAL_LAKEBASE_RESOURCE": "env-fallback"}),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()
            assert session is lakebase_session

            # instance_name should fall back to env
            mock_get_lakebase_session.assert_called_once_with(
                "env-fallback", "fake-token", "user@example.com"
            )

            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

    @pytest.mark.asyncio
    async def test_no_configured_instance_and_no_binding_raises(self):
        """No invented "kasal-lakebase" default: a clear error instead."""
        from src.core.exceptions import LakebaseNotConfiguredError

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.db.database_router.get_lakebase_session") as get_session,
            patch(
                "src.utils.databricks_app.LakebaseAppResource.from_env",
                return_value=None,
            ),
            patch.dict("os.environ", {"KASAL_LAKEBASE_RESOURCE": ""}),
        ):
            from src.db.database_router import get_smart_db_session

            with pytest.raises(LakebaseNotConfiguredError):
                await get_smart_db_session().__anext__()
        get_session.assert_not_called()
