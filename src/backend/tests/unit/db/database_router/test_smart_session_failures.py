"""get_smart_db_session when Lakebase fails: retries, fallback, post-yield errors and GeneratorExit."""

from contextvars import Token
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import LakebaseUnavailableError

from .support import make_async_ctx


class TestGetSmartDbSessionLakebaseFallback:
    """Tests for get_smart_db_session when Lakebase connection fails BEFORE yield."""

    @pytest.mark.asyncio
    async def test_falls_back_to_regular_db_on_connection_failure_during_startup(self):
        """When Lakebase fails before yield and fallback is allowed (startup), fall back to regular DB."""
        regular_session = AsyncMock()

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

        # get_lakebase_session raises an error (connection failure before yield)
        # Must return a new _FailingCtx each time since the retry loop calls it 3 times
        class _FailingCtx:
            async def __aenter__(self):
                raise ConnectionError("Lakebase unreachable")

            async def __aexit__(self, *args):
                return False

        mock_regular_factory = MagicMock(return_value=make_async_ctx(regular_session))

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
                side_effect=lambda *a, **kw: _FailingCtx(),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.database_router.async_session_factory", mock_regular_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
            patch("src.db.database_router.is_fallback_allowed", return_value=True),
            patch("src.db.database_router.asyncio.sleep", new_callable=AsyncMock),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()

            # Should get the regular session as fallback
            assert session is regular_session

            # Finish the generator
            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()

            regular_session.commit.assert_awaited_once()
            regular_session.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_raises_lakebase_unavailable_when_fallback_disabled(self):
        """When Lakebase fails and fallback is NOT allowed (runtime), raise LakebaseUnavailableError."""
        from src.core.exceptions import LakebaseUnavailableError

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

        class _FailingCtx:
            async def __aenter__(self):
                raise ConnectionError("Lakebase unreachable")

            async def __aexit__(self, *args):
                return False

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
                side_effect=lambda *a, **kw: _FailingCtx(),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.database_router.is_fallback_allowed", return_value=False),
            patch("src.db.database_router.asyncio.sleep", new_callable=AsyncMock),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            with pytest.raises(LakebaseUnavailableError):
                await gen.__anext__()

    @pytest.mark.asyncio
    async def test_retry_succeeds_on_second_attempt(self):
        """When Lakebase fails once then succeeds, the second attempt works."""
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

        call_count = 0

        class _IntermittentCtx:
            async def __aenter__(self):
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    raise ConnectionError("first attempt fails")
                return lakebase_session

            async def __aexit__(self, *args):
                return False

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
                side_effect=lambda *a, **kw: _IntermittentCtx(),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.engine_state._request_session", mock_request_session),
            patch("src.db.database_router.record_successful_connection") as mock_record,
            patch("src.db.database_router.asyncio.sleep", new_callable=AsyncMock),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()

            assert session is lakebase_session
            mock_record.assert_called_once()

    @pytest.mark.asyncio
    async def test_retry_uses_exponential_backoff(self):
        """Verify retry loop calls asyncio.sleep with exponential backoff delays."""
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

        class _FailingCtx:
            async def __aenter__(self):
                raise ConnectionError("Lakebase unreachable")

            async def __aexit__(self, *args):
                return False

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
                side_effect=lambda *a, **kw: _FailingCtx(),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch("src.db.database_router.is_fallback_allowed", return_value=False),
            patch(
                "src.db.database_router.asyncio.sleep", new_callable=AsyncMock
            ) as mock_sleep,
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            with pytest.raises(LakebaseUnavailableError):
                await gen.__anext__()

            # Should have slept twice (before retry 2 and retry 3)
            assert mock_sleep.await_count == 2
            mock_sleep.assert_any_await(0.5)
            mock_sleep.assert_any_await(1.0)

    @pytest.mark.asyncio
    async def test_fallback_regular_db_rollbacks_on_handler_error(self):
        """When Lakebase fails pre-yield (startup) and the handler errors on regular DB, rollback."""
        regular_session = AsyncMock()

        lakebase_config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
            "instance_name": "test-instance",
        }

        mock_token = MagicMock(spec=Token)
        mock_request_session = MagicMock()
        mock_request_session.set.return_value = mock_token

        class _FailingCtx:
            async def __aenter__(self):
                raise ConnectionError("Lakebase unreachable")

            async def __aexit__(self, *args):
                return False

        mock_regular_factory = MagicMock(return_value=make_async_ctx(regular_session))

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
                side_effect=lambda *a, **kw: _FailingCtx(),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.db.database_router.async_session_factory", mock_regular_factory),
            patch("src.db.engine_state._request_session", mock_request_session),
            patch("src.db.database_router.is_fallback_allowed", return_value=True),
            patch("src.db.database_router.asyncio.sleep", new_callable=AsyncMock),
        ):
            from src.db.database_router import get_smart_db_session

            gen = get_smart_db_session()
            session = await gen.__anext__()
            assert session is regular_session

            # Simulate request handler raising an error
            with pytest.raises(RuntimeError, match="handler boom"):
                await gen.athrow(RuntimeError("handler boom"))

            regular_session.rollback.assert_awaited_once()
            regular_session.commit.assert_not_awaited()
            regular_session.close.assert_awaited_once()


class TestGetSmartDbSessionLakebasePostYieldError:
    """Tests for get_smart_db_session when Lakebase errors AFTER yield (during request)."""

    @pytest.mark.asyncio
    async def test_re_raises_when_lakebase_errors_after_yield(self):
        """When Lakebase session yields but the handler raises, re-raise without fallback."""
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

            # Simulate the request handler raising an error after yield
            with pytest.raises(RuntimeError, match="request processing error"):
                await gen.athrow(RuntimeError("request processing error"))

            # The generator should NOT fall through to regular DB
            mock_request_session.reset.assert_called_once_with(mock_token)


class TestGetSmartDbSessionGeneratorExit:
    """Tests for get_smart_db_session GeneratorExit behavior."""

    @pytest.mark.asyncio
    async def test_lakebase_generator_exit_returns_cleanly(self):
        """When GeneratorExit is thrown on the Lakebase path, the generator returns cleanly."""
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

            # Close the generator (triggers GeneratorExit inside)
            await gen.aclose()

            # Should complete without error
            mock_request_session.reset.assert_called_once_with(mock_token)

    @pytest.mark.asyncio
    async def test_regular_db_generator_exit_returns_cleanly(self):
        """When GeneratorExit is thrown on the regular DB path, cleanup happens."""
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

            # Close the generator
            await gen.aclose()

            # Session cleanup should still occur
            mock_request_session.reset.assert_called_once_with(mock_token)
            mock_session.close.assert_awaited_once()


class TestGetSmartDbSessionLakebaseResetError:
    """Tests for _request_session.reset ValueError handling in the Lakebase path."""

    @pytest.mark.asyncio
    async def test_lakebase_reset_value_error_suppressed(self):
        """If _request_session.reset raises ValueError on Lakebase path, it is suppressed."""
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
        mock_request_session.reset.side_effect = ValueError("wrong context")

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

            # Finish the generator - should not raise despite ValueError on reset
            with pytest.raises(StopAsyncIteration):
                await gen.__anext__()
