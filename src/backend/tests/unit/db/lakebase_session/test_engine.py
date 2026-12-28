"""LakebaseSessionFactory: the connection string and creating, refreshing and disposing its engine."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# LakebaseSessionFactory.get_connection_string
# ---------------------------------------------------------------------------
class TestGetConnectionString:
    """Tests for get_connection_string URL construction."""

    @pytest.mark.asyncio
    async def test_builds_correct_postgresql_url(self):
        """Test that the connection string has the expected format."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(instance_name="my-instance")

        mock_instance = MagicMock()
        mock_instance.state = "AVAILABLE"
        mock_instance.read_write_dns = "lb-host.example.com"

        mock_client = MagicMock()
        mock_client.database.get_database_instance.return_value = mock_instance

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            with patch.object(
                factory, "_get_username", new_callable=AsyncMock, return_value="myuser"
            ):
                with patch.object(
                    factory,
                    "_refresh_token",
                    new_callable=AsyncMock,
                    return_value="tok",
                ):
                    url = await factory.get_connection_string()

        assert (
            url == "postgresql+asyncpg://myuser"
            ":placeholder@lb-host.example.com:5432/databricks_postgres"
        )

    @pytest.mark.asyncio
    async def test_raises_when_instance_not_ready(self):
        """Test ValueError when the Lakebase instance is in a non-ready state."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(instance_name="my-instance")

        mock_instance = MagicMock()
        mock_instance.state = "CREATING"
        mock_instance.read_write_dns = "host.example.com"

        mock_client = MagicMock()
        mock_client.database.get_database_instance.return_value = mock_instance

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            with pytest.raises(ValueError, match="not ready"):
                await factory.get_connection_string()

    @pytest.mark.asyncio
    async def test_accepts_ready_state(self):
        """Test that 'READY' state is also accepted."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(instance_name="inst")

        mock_instance = MagicMock()
        mock_instance.state = "READY"
        mock_instance.read_write_dns = "host.example.com"

        mock_client = MagicMock()
        mock_client.database.get_database_instance.return_value = mock_instance

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            return_value=mock_client,
        ):
            with patch.object(
                factory, "_get_username", new_callable=AsyncMock, return_value="u"
            ):
                with patch.object(
                    factory, "_refresh_token", new_callable=AsyncMock, return_value="t"
                ):
                    url = await factory.get_connection_string()

        assert "host.example.com" in url

    @pytest.mark.asyncio
    async def test_propagates_workspace_client_error(self):
        """Test that errors from _get_workspace_client propagate."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        with patch.object(
            factory,
            "_get_workspace_client",
            new_callable=AsyncMock,
            side_effect=RuntimeError("auth fail"),
        ):
            with pytest.raises(RuntimeError, match="auth fail"):
                await factory.get_connection_string()


# ---------------------------------------------------------------------------
# LakebaseSessionFactory.create_engine
# ---------------------------------------------------------------------------
class TestCreateEngine:
    """Tests for create_engine method."""

    @pytest.mark.asyncio
    async def test_creates_engine_and_session_factory(self):
        """Test that create_engine creates engine, session factory, and starts refresh task."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_engine = MagicMock()
        mock_engine.sync_engine = MagicMock()
        mock_sf = MagicMock()
        mock_task = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=mock_engine
            ) as mock_cae:
                with patch(
                    "src.db.lakebase_session.async_sessionmaker", return_value=mock_sf
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=mock_task,
                        ):
                            await factory.create_engine()

        assert factory._engine is mock_engine
        assert factory._session_factory is mock_sf
        assert factory._refresh_task is mock_task

        # Verify engine was created with expected parameters
        mock_cae.assert_called_once()
        call_kwargs = mock_cae.call_args
        assert call_kwargs[0][0] == "postgresql+asyncpg://u" ":p@h/d"
        assert call_kwargs[1]["pool_pre_ping"] is False
        assert call_kwargs[1]["pool_size"] == 5
        assert call_kwargs[1]["max_overflow"] == 10

    @pytest.mark.asyncio
    async def test_disposes_existing_engine_before_creating_new(self):
        """Test that an existing engine is disposed before creating a new one."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        old_engine = AsyncMock()
        factory._engine = old_engine

        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ):
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        old_engine.dispose.assert_awaited_once()
        assert factory._engine is new_engine

    @pytest.mark.asyncio
    async def test_cancels_existing_refresh_task(self):
        """Test that an existing refresh task is cancelled before creating a new one."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        old_task = MagicMock()
        old_task.done.return_value = False
        factory._refresh_task = old_task

        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ):
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        old_task.cancel.assert_called_once()

    @pytest.mark.asyncio
    async def test_skips_cancel_if_refresh_task_already_done(self):
        """Test that a completed refresh task is not cancelled."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        old_task = MagicMock()
        old_task.done.return_value = True
        factory._refresh_task = old_task

        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ):
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        old_task.cancel.assert_not_called()

    @pytest.mark.asyncio
    async def test_propagates_connection_string_error(self):
        """Test that errors from get_connection_string propagate."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            side_effect=ValueError("bad config"),
        ):
            with pytest.raises(ValueError, match="bad config"):
                await factory.create_engine()

    @pytest.mark.asyncio
    async def test_session_factory_config(self):
        """Test that async_sessionmaker is configured correctly."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_engine = MagicMock()
        mock_engine.sync_engine = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=mock_engine
            ):
                with patch("src.db.lakebase_session.async_sessionmaker") as mock_asm:
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        from sqlalchemy.ext.asyncio import AsyncSession as RealAsyncSession

        # Verify kwargs individually for robustness
        call_kwargs = mock_asm.call_args[1]
        assert call_kwargs["expire_on_commit"] is False
        assert call_kwargs["autoflush"] is False
        assert call_kwargs["class_"] is RealAsyncSession
        # First positional arg should be the engine
        assert mock_asm.call_args[0][0] is mock_engine


class TestEngineLifecycle:
    """Engine edge cases: background refresh, dispose errors, NullPool, token injection, loop checks."""

    @pytest.mark.asyncio
    async def test_background_refresh_logs_success_then_cancels(self):
        """Line 205: successful background refresh logs completion, then cancellation breaks loop."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory(instance_name="bg-inst")
        sleep_calls = 0

        async def fake_sleep(_seconds):
            nonlocal sleep_calls
            sleep_calls += 1
            if sleep_calls >= 2:
                raise asyncio.CancelledError
            # first sleep returns normally

        with patch.object(
            factory, "_refresh_token", new_callable=AsyncMock
        ) as mock_refresh:
            with patch("src.db.lakebase_session.asyncio.sleep", side_effect=fake_sleep):
                await factory._schedule_token_refresh()

        # One successful refresh happened (line 204-205), then second sleep cancelled
        mock_refresh.assert_awaited_once()
        assert sleep_calls == 2

    @pytest.mark.asyncio
    async def test_create_engine_swallows_dispose_error(self):
        """Lines 276-277: dispose error on old engine is swallowed."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        old_engine = AsyncMock()
        old_engine.dispose.side_effect = RuntimeError("event loop closed")
        factory._engine = old_engine

        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ):
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        old_engine.dispose.assert_awaited_once()
        assert factory._engine is new_engine

    @pytest.mark.asyncio
    async def test_create_engine_uses_nullpool_and_starts_refresh_task(
        self, monkeypatch
    ):
        """NullPool branch still starts the background refresh task.

        Regression: deployed apps set USE_NULLPOOL=true and hand the raw
        _session_factory to activate_lakebase, bypassing get_session()'s lazy
        refresh — without the background task the do_connect token freezes at
        engine creation and every connection fails once it expires (~60 min),
        surfacing as "password authentication failed" / "Failed to create
        execution record".
        """
        from sqlalchemy.pool import NullPool

        from src.db.lakebase_session import LakebaseSessionFactory

        monkeypatch.setenv("USE_NULLPOOL", "true")
        factory = LakebaseSessionFactory("test-instance")
        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()
        mock_task = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ) as mock_cae:
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=mock_task,
                        ) as mock_create_task:
                            await factory.create_engine()

        # NullPool path: poolclass=NullPool, no pool_size, refresh task STARTED
        call_kwargs = mock_cae.call_args[1]
        assert call_kwargs["poolclass"] is NullPool
        assert "pool_size" not in call_kwargs
        mock_create_task.assert_called_once()
        assert factory._refresh_task is mock_task

    @pytest.mark.asyncio
    async def test_create_engine_survives_cancel_on_closed_loop_task(self):
        """An old refresh task whose loop is gone must not break engine recreation."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        old_task = MagicMock()
        old_task.done.return_value = False
        old_task.cancel.side_effect = RuntimeError("Event loop is closed")
        factory._refresh_task = old_task

        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ):
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch("src.db.lakebase_session.event"):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        assert factory._engine is new_engine

    @pytest.mark.asyncio
    async def test_do_connect_injects_token(self):
        """Line 327: the inject_token event listener sets cparams['password'] from holder."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        factory._token_holder["token"] = "injected-token"
        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        captured = {}

        def fake_listens_for(target, name):
            def decorator(fn):
                captured["fn"] = fn
                return fn

            return decorator

        with patch.object(
            factory,
            "get_connection_string",
            new_callable=AsyncMock,
            return_value="postgresql+asyncpg://u" ":p@h/d",
        ):
            with patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ):
                with patch(
                    "src.db.lakebase_session.async_sessionmaker",
                    return_value=MagicMock(),
                ):
                    with patch(
                        "src.db.lakebase_session.event.listens_for",
                        side_effect=fake_listens_for,
                    ):
                        with patch(
                            "src.db.lakebase_session.asyncio.create_task",
                            return_value=MagicMock(),
                        ):
                            await factory.create_engine()

        cparams = {}
        captured["fn"](MagicMock(), MagicMock(), [], cparams)
        assert cparams["password"] == "injected-token"

    @pytest.mark.asyncio
    async def test_create_engine_loop_id_runtime_error(self):
        """Lines 340-341: engine_loop_id set to None when no running loop available."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        new_engine = MagicMock()
        new_engine.sync_engine = MagicMock()

        with (
            patch.object(
                factory,
                "get_connection_string",
                new_callable=AsyncMock,
                return_value="postgresql+asyncpg://u" ":p@h/d",
            ),
            patch(
                "src.db.lakebase_session.create_async_engine", return_value=new_engine
            ),
            patch(
                "src.db.lakebase_session.async_sessionmaker",
                return_value=MagicMock(),
            ),
            patch("src.db.lakebase_session.event"),
            patch(
                "src.db.lakebase_session.asyncio.create_task",
                return_value=MagicMock(),
            ),
            patch(
                "src.db.lakebase_session.asyncio.get_running_loop",
                side_effect=RuntimeError("no loop"),
            ),
        ):
            await factory.create_engine()

        assert factory._engine_loop_id is None

    def test_is_engine_loop_stale_runtime_error(self):
        """Lines 362-363: _is_engine_loop_stale returns True on RuntimeError (no running loop)."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        factory._engine = MagicMock()
        factory._engine_loop_id = 12345  # not None so we reach the loop check

        with patch(
            "src.db.lakebase_session.asyncio.get_running_loop",
            side_effect=RuntimeError("no loop"),
        ):
            assert factory._is_engine_loop_stale() is True

    @pytest.mark.asyncio
    async def test_dispose_swallows_engine_dispose_error(self):
        """Lines 416-417: dispose() swallows errors from engine.dispose()."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_engine = AsyncMock()
        mock_engine.dispose.side_effect = RuntimeError("loop closed")
        factory._engine = mock_engine
        factory._session_factory = MagicMock()

        await factory.dispose()

        mock_engine.dispose.assert_awaited_once()
        assert factory._engine is None
        assert factory._session_factory is None
        assert factory._engine_loop_id is None
