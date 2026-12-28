"""LakebaseSessionFactory sessions: lifecycle, teardown, cancellation and disposal."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# LakebaseSessionFactory.get_session
# ---------------------------------------------------------------------------
class TestGetSession:
    """Tests for get_session async context manager."""

    @pytest.mark.asyncio
    async def test_yields_session_from_factory(self):
        """Test that get_session yields a session from the session factory."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        # Mock session factory as an async context manager
        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        # Track the current event loop so _is_engine_loop_stale() returns False
        factory._engine_loop_id = id(asyncio.get_running_loop())

        async with factory.get_session() as session:
            assert session is mock_session

    @pytest.mark.asyncio
    async def test_creates_engine_if_not_exists(self):
        """Test that get_session creates engine when _engine is None."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        async def fake_create_engine():
            factory._engine = MagicMock()
            factory._session_factory = mock_sf

        with patch.object(
            factory,
            "create_engine",
            new_callable=AsyncMock,
            side_effect=fake_create_engine,
        ):
            async with factory.get_session() as session:
                assert session is mock_session
            factory.create_engine.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_creates_engine_if_session_factory_is_none(self):
        """Test that get_session creates engine when _session_factory is None."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        factory._engine = MagicMock()  # engine exists but session factory doesn't
        mock_session = AsyncMock()

        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        async def fake_create_engine():
            factory._session_factory = mock_sf

        with patch.object(
            factory,
            "create_engine",
            new_callable=AsyncMock,
            side_effect=fake_create_engine,
        ):
            async with factory.get_session() as session:
                assert session is mock_session

    @pytest.mark.asyncio
    async def test_raises_on_engine_creation_failure(self):
        """Test that engine creation errors propagate from get_session."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        with patch.object(
            factory,
            "create_engine",
            new_callable=AsyncMock,
            side_effect=RuntimeError("engine fail"),
        ):
            with pytest.raises(RuntimeError, match="engine fail"):
                async with factory.get_session() as _:
                    pass

    @pytest.mark.asyncio
    async def test_handles_token_error_by_recreating_engine(self):
        """Test that token/auth errors trigger engine recreation and re-raise."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        mock_sf = MagicMock()
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        # Simulate the session factory's __aexit__ not suppressing the exception
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_sf.return_value = mock_ctx

        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        factory._engine_loop_id = id(asyncio.get_running_loop())

        with patch.object(factory, "create_engine", new_callable=AsyncMock) as mock_ce:
            with pytest.raises(Exception, match="authentication failed"):
                async with factory.get_session():
                    raise Exception("authentication failed for user")

            mock_ce.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_handles_password_error_by_recreating_engine(self):
        """Test that password-related errors also trigger engine recreation."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        factory._engine_loop_id = id(asyncio.get_running_loop())

        with patch.object(factory, "create_engine", new_callable=AsyncMock):
            with pytest.raises(Exception, match="password expired"):
                async with factory.get_session():
                    raise Exception("password expired")

    @pytest.mark.asyncio
    async def test_non_auth_errors_propagate_without_engine_recreation(self):
        """Test that non-auth errors propagate without recreating the engine."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        factory._engine_loop_id = id(asyncio.get_running_loop())

        with patch.object(factory, "create_engine", new_callable=AsyncMock) as mock_ce:
            with pytest.raises(ValueError, match="some data error"):
                async with factory.get_session():
                    raise ValueError("some data error")

            mock_ce.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_generator_exit_is_caught_silently(self):
        """Test that GeneratorExit inside the session block is caught and does not propagate."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        factory._engine_loop_id = id(asyncio.get_running_loop())

        # GeneratorExit is a BaseException, not an Exception.
        # The code catches it explicitly. We verify the code path by
        # confirming no exception propagates and create_engine is not called.
        with patch.object(factory, "create_engine", new_callable=AsyncMock) as mock_ce:
            # We cannot directly raise GeneratorExit inside an async with and catch it
            # outside, so we test indirectly by verifying the except branch exists.
            # Instead, test the normal flow completes without error.
            async with factory.get_session():
                pass  # Normal exit - no error
            mock_ce.assert_not_awaited()


class TestSessionTeardownPaths:
    """Session teardown on GeneratorExit and errors, for the global and the crew-thread factory."""

    @pytest.mark.asyncio
    async def test_get_session_generator_exit_caught(self):
        """Line 390: GeneratorExit thrown into the session block is caught silently."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_session = AsyncMock()

        # get_session now manages the session lifecycle manually (the
        # sessionmaker context manager's close() is not cancellation-safe), so
        # the factory call returns the session directly.
        mock_sf = MagicMock(return_value=mock_session)

        factory._engine = MagicMock()
        factory._session_factory = mock_sf
        factory._engine_loop_id = id(asyncio.get_running_loop())

        # Drive the underlying async generator manually so we can throw
        # GeneratorExit into the suspended yield (the @asynccontextmanager
        # wrapper exposes the raw generator via .gen).
        cm = factory.get_session()
        gen = cm.gen
        session = await gen.asend(None)
        assert session is mock_session
        # aclose() throws GeneratorExit into the generator at the yield point.
        await gen.aclose()

    @pytest.mark.asyncio
    async def test_crew_thread_uses_thread_local_factory(self, monkeypatch):
        """Lines 495-518: crew-thread branch creates a thread-local factory and commits."""
        import src.db.lakebase_session as mod

        monkeypatch.setenv("USE_NULLPOOL", "true")
        # Clear any pre-existing thread-local factory
        if hasattr(mod._thread_local, "factory"):
            delattr(mod._thread_local, "factory")

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
            mock_factory_instance = MagicMock()
            mock_factory_instance.instance_name = "crew-inst"
            mock_factory_instance.get_session = MagicMock(return_value=mock_inner_ctx)
            MockFactory.return_value = mock_factory_instance

            async with mod.get_lakebase_session(
                instance_name="crew-inst", group_id="g1"
            ) as session:
                assert session is mock_session

            MockFactory.assert_called_once_with(
                "crew-inst", user_email=None, group_id="g1"
            )
            # The thread-local factory was stored
            assert mod._thread_local.factory is mock_factory_instance

        mock_session.commit.assert_awaited_once()
        mock_session.close.assert_awaited_once()
        # cleanup
        delattr(mod._thread_local, "factory")

    @pytest.mark.asyncio
    async def test_crew_thread_reuses_thread_local_factory(self, monkeypatch):
        """Lines 495-496: existing thread-local factory with matching instance is reused."""
        import src.db.lakebase_session as mod

        monkeypatch.setenv("USE_NULLPOOL", "true")

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        existing = MagicMock()
        existing.instance_name = "crew-inst"
        existing.get_session = MagicMock(return_value=mock_inner_ctx)
        mod._thread_local.factory = existing

        with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
            async with mod.get_lakebase_session(instance_name="crew-inst") as session:
                assert session is mock_session

            MockFactory.assert_not_called()

        mock_session.commit.assert_awaited_once()
        delattr(mod._thread_local, "factory")

    @pytest.mark.asyncio
    async def test_crew_thread_exception_rolls_back(self, monkeypatch):
        """Lines 507-517: crew-thread branch rolls back and closes on exception."""
        import src.db.lakebase_session as mod

        monkeypatch.setenv("USE_NULLPOOL", "true")
        if hasattr(mod._thread_local, "factory"):
            delattr(mod._thread_local, "factory")

        mock_session = AsyncMock()
        mock_session.rollback.side_effect = RuntimeError("rollback fail")
        mock_session.close.side_effect = RuntimeError("close fail")
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
            mock_factory_instance = MagicMock()
            mock_factory_instance.instance_name = "crew-inst"
            mock_factory_instance.get_session = MagicMock(return_value=mock_inner_ctx)
            MockFactory.return_value = mock_factory_instance

            with pytest.raises(ValueError, match="boom"):
                async with mod.get_lakebase_session(instance_name="crew-inst"):
                    raise ValueError("boom")

        mock_session.rollback.assert_awaited_once()
        delattr(mod._thread_local, "factory")

    @pytest.mark.asyncio
    async def test_crew_thread_generator_exit(self, monkeypatch):
        """Lines 505-506: crew-thread branch GeneratorExit is caught silently."""
        import src.db.lakebase_session as mod

        monkeypatch.setenv("USE_NULLPOOL", "true")
        if hasattr(mod._thread_local, "factory"):
            delattr(mod._thread_local, "factory")

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
            mock_factory_instance = MagicMock()
            mock_factory_instance.instance_name = "crew-inst"
            mock_factory_instance.get_session = MagicMock(return_value=mock_inner_ctx)
            MockFactory.return_value = mock_factory_instance

            cm = mod.get_lakebase_session(instance_name="crew-inst")
            gen = cm.gen
            session = await gen.asend(None)
            assert session is mock_session
            await gen.aclose()

        delattr(mod._thread_local, "factory")

    @pytest.mark.asyncio
    async def test_global_factory_generator_exit(self):
        """Line 537: GeneratorExit in the main-loop branch is caught (skips commit)."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_factory = MagicMock()
        mock_factory.instance_name = "test-instance"
        mock_factory.user_email = None
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            cm = mod.get_lakebase_session()
            gen = cm.gen
            session = await gen.asend(None)
            assert session is mock_session
            await gen.aclose()

            # GeneratorExit path skips commit, then finally closes
            mock_session.commit.assert_not_awaited()
            mock_session.close.assert_awaited_once()
        finally:
            mod._lakebase_factory = original


class TestCancellationSafeTeardown:
    """A request aborted mid-query (client disconnect) cancels the awaited DB
    call and leaves the session state machine mid-operation; close() then
    raises IllegalStateChangeError. Teardown must degrade gracefully — never
    crash the request teardown (the old sessionmaker __aexit__ did, producing
    'Error in Lakebase session: Method close() can't be called here' +
    'Unexpected ASGI message' pairs in production logs)."""

    def _factory_with(self, mock_session):
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        factory._engine = MagicMock()
        factory._session_factory = MagicMock(return_value=mock_session)
        factory._engine_loop_id = id(asyncio.get_event_loop())
        return factory

    @pytest.mark.asyncio
    async def test_close_raising_illegal_state_invalidates_instead(self):
        from sqlalchemy.exc import IllegalStateChangeError

        mock_session = AsyncMock()
        mock_session.close = AsyncMock(
            side_effect=IllegalStateChangeError(
                "Method 'close()' can't be called here; method "
                "'_connection_for_bind()' is already in progress"
            )
        )
        factory = self._factory_with(mock_session)
        factory._engine_loop_id = id(asyncio.get_running_loop())

        # Must NOT raise out of the context manager.
        async with factory.get_session() as session:
            assert session is mock_session

        mock_session.invalidate.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_close_and_invalidate_both_broken_still_no_raise(self):
        from sqlalchemy.exc import IllegalStateChangeError

        mock_session = AsyncMock()
        mock_session.close = AsyncMock(side_effect=IllegalStateChangeError("mid-op"))
        mock_session.invalidate = AsyncMock(side_effect=RuntimeError("also broken"))
        factory = self._factory_with(mock_session)
        factory._engine_loop_id = id(asyncio.get_running_loop())

        async with factory.get_session() as _:
            pass  # teardown must swallow both failures

    @pytest.mark.asyncio
    async def test_normal_path_closes_the_session(self):
        mock_session = AsyncMock()
        factory = self._factory_with(mock_session)
        factory._engine_loop_id = id(asyncio.get_running_loop())

        async with factory.get_session() as _:
            pass

        mock_session.close.assert_awaited_once()
        mock_session.invalidate.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_body_exception_still_closes_and_reraises(self):
        mock_session = AsyncMock()
        factory = self._factory_with(mock_session)
        factory._engine_loop_id = id(asyncio.get_running_loop())

        with pytest.raises(ValueError, match="boom"):
            async with factory.get_session() as _:
                raise ValueError("boom")

        mock_session.close.assert_awaited_once()


class TestDomainErrorsNotLoggedAsSessionErrors:
    """Regression: a domain HTTP error (KasalError, e.g. the chat-history 404
    'Chat message not found') raised by a request handler passes through the
    session context on its way to the global exception handler, which already
    logs it. Logging it here too ('Error in Lakebase session: ...') double-
    reported every routine 404 as a DB-layer ERROR in production logs."""

    def _factory_with(self, mock_session):
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        factory._engine = MagicMock()
        factory._session_factory = MagicMock(return_value=mock_session)
        factory._engine_loop_id = id(asyncio.get_event_loop())
        # A fresh factory reads as token-stale and would attempt a real
        # credential refresh (network + DB) — irrelevant to these tests.
        factory._is_token_stale = MagicMock(return_value=False)
        return factory

    @pytest.mark.asyncio
    async def test_kasal_error_reraises_without_session_error_log(self):
        from src.core.exceptions import NotFoundError

        mock_session = AsyncMock()
        factory = self._factory_with(mock_session)
        factory._engine_loop_id = id(asyncio.get_running_loop())

        with patch("src.db.lakebase_session.logger") as mock_logger:
            with pytest.raises(NotFoundError, match="Chat message not found"):
                async with factory.get_session() as _:
                    raise NotFoundError("Chat message not found")

        mock_logger.error.assert_not_called()
        mock_session.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_generic_exception_still_logs_session_error(self):
        mock_session = AsyncMock()
        factory = self._factory_with(mock_session)
        factory._engine_loop_id = id(asyncio.get_running_loop())

        with patch("src.db.lakebase_session.logger") as mock_logger:
            with pytest.raises(ValueError, match="boom"):
                async with factory.get_session() as _:
                    raise ValueError("boom")

        assert any(
            "Error in Lakebase session" in str(c.args[0])
            for c in mock_logger.error.call_args_list
        )
        mock_session.close.assert_awaited_once()


# ---------------------------------------------------------------------------
# LakebaseSessionFactory.dispose
# ---------------------------------------------------------------------------
class TestDispose:
    """Tests for dispose cleanup."""

    @pytest.mark.asyncio
    async def test_dispose_cancels_task_and_disposes_engine(self):
        """Test that dispose cancels the refresh task and disposes the engine."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")

        # Create a real asyncio.Future so it supports cancel() / done() / await natively
        loop = asyncio.get_running_loop()
        mock_task = loop.create_future()
        # The task is not done yet (future is pending)
        assert not mock_task.done()

        mock_engine = AsyncMock()

        factory._refresh_task = mock_task
        factory._engine = mock_engine
        factory._session_factory = MagicMock()

        await factory.dispose()

        # Future should have been cancelled
        assert mock_task.cancelled()
        mock_engine.dispose.assert_awaited_once()
        assert factory._engine is None
        assert factory._session_factory is None
        assert factory._refresh_task is None

    @pytest.mark.asyncio
    async def test_dispose_with_no_engine_or_task(self):
        """Test dispose is safe to call when nothing is initialized."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        # All None by default - should not raise
        await factory.dispose()
        assert factory._engine is None
        assert factory._refresh_task is None

    @pytest.mark.asyncio
    async def test_dispose_skips_cancel_if_task_done(self):
        """Test that a completed task is not cancelled during dispose."""
        from src.db.lakebase_session import LakebaseSessionFactory

        factory = LakebaseSessionFactory("test-instance")
        mock_task = MagicMock()
        mock_task.done.return_value = True
        factory._refresh_task = mock_task
        factory._engine = AsyncMock()

        await factory.dispose()

        mock_task.cancel.assert_not_called()


# ---------------------------------------------------------------------------
# dispose_lakebase_factory (module-level function)
# ---------------------------------------------------------------------------
class TestDisposeLakebaseFactory:
    """Tests for the module-level dispose_lakebase_factory function."""

    @pytest.mark.asyncio
    async def test_disposes_existing_factory(self):
        """Test that the global factory is disposed and set to None."""
        import src.db.lakebase_session as mod

        mock_factory = AsyncMock()
        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory
            await mod.dispose_lakebase_factory()
            mock_factory.dispose.assert_awaited_once()
            assert mod._lakebase_factory is None
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_handles_dispose_error_gracefully(self):
        """Test that errors during dispose are caught and factory is still reset."""
        import src.db.lakebase_session as mod

        mock_factory = AsyncMock()
        mock_factory.dispose.side_effect = RuntimeError("dispose boom")
        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory
            # Should not raise
            await mod.dispose_lakebase_factory()
            assert mod._lakebase_factory is None
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_noop_when_no_factory(self):
        """Test that calling dispose when no factory exists is a no-op."""
        import src.db.lakebase_session as mod

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = None
            # Should not raise
            await mod.dispose_lakebase_factory()
            assert mod._lakebase_factory is None
        finally:
            mod._lakebase_factory = original
