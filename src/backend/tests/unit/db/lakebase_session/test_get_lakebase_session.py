"""get_lakebase_session: commit, rollback, close failures and factory reuse."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# get_lakebase_session (module-level async context manager)
# ---------------------------------------------------------------------------
class TestGetLakebaseSession:
    """Tests for the get_lakebase_session module-level context manager."""

    @pytest.mark.asyncio
    async def test_normal_flow_commits_on_success(self):
        """Test that a successful block results in commit and close."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_factory = AsyncMock()

        # Make get_session return an async context manager yielding mock_session
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = None

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            async with mod.get_lakebase_session() as session:
                assert session is mock_session

            mock_session.commit.assert_awaited_once()
            mock_session.close.assert_awaited_once()
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_exception_flow_rollbacks_and_reraises(self):
        """Test that an exception triggers rollback and re-raise."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_factory = AsyncMock()

        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = None

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            with pytest.raises(ValueError, match="test error"):
                async with mod.get_lakebase_session():
                    raise ValueError("test error")

            mock_session.rollback.assert_awaited_once()
            mock_session.commit.assert_not_awaited()
            mock_session.close.assert_awaited_once()
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_rollback_failure_is_swallowed(self):
        """Test that a failing rollback does not mask the original exception."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_session.rollback.side_effect = RuntimeError("rollback broken")
        mock_factory = AsyncMock()

        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = None

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            with pytest.raises(ValueError, match="original error"):
                async with mod.get_lakebase_session():
                    raise ValueError("original error")
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_session_close_failure_is_swallowed(self):
        """Test that a failure in session.close() does not propagate."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_session.close.side_effect = RuntimeError("close broken")
        mock_factory = AsyncMock()

        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = None

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            # Should not raise despite close failure
            async with mod.get_lakebase_session():
                pass

            mock_session.commit.assert_awaited_once()
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_close_failure_during_exception_is_swallowed(self):
        """Test that close failure during exception handling does not mask the original."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_session.close.side_effect = RuntimeError("close broken too")
        mock_factory = AsyncMock()

        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = None

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            with pytest.raises(TypeError, match="original"):
                async with mod.get_lakebase_session():
                    raise TypeError("original")
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_creates_new_factory_when_none_exists(self, monkeypatch):
        """Test that a new factory is created when _lakebase_factory is None."""
        import src.db.lakebase_session as mod

        monkeypatch.setenv("KASAL_LAKEBASE_RESOURCE", "env-instance")

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = None

            with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
                mock_factory_instance = MagicMock()
                mock_factory_instance.instance_name = "env-instance"
                mock_factory_instance.user_token = None
                mock_factory_instance.user_email = None
                mock_factory_instance.get_session = MagicMock(
                    return_value=mock_inner_ctx
                )
                MockFactory.return_value = mock_factory_instance

                async with mod.get_lakebase_session() as session:
                    assert session is mock_session

                MockFactory.assert_called_once_with(
                    "env-instance", user_email=None, group_id=None
                )
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_creates_new_factory_on_instance_name_change(self):
        """Test factory recreation when instance_name differs."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        old_factory = MagicMock()
        old_factory.instance_name = "old-instance"

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = old_factory

            with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
                mock_factory_instance = MagicMock()
                mock_factory_instance.instance_name = "new-instance"
                mock_factory_instance.user_email = None
                mock_factory_instance.get_session = MagicMock(
                    return_value=mock_inner_ctx
                )
                MockFactory.return_value = mock_factory_instance

                async with mod.get_lakebase_session(instance_name="new-instance"):
                    pass

                MockFactory.assert_called_once_with(
                    "new-instance", user_email=None, group_id=None
                )
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_user_token_is_ignored_for_auth(self):
        """Test that user_token parameter is accepted but does not trigger engine recreation."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_factory = MagicMock()
        mock_factory.instance_name = "test-instance"
        mock_factory.user_email = None
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.create_engine = AsyncMock()

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            # user_token is accepted but NOT used for auth — no engine recreation
            async with mod.get_lakebase_session(user_token="some-token"):
                pass

            mock_factory.create_engine.assert_not_awaited()
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_email_change_triggers_engine_recreation(self):
        """Test that providing a new email triggers create_engine."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_factory = MagicMock()
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = "old@example.com"
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.create_engine = AsyncMock()

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            async with mod.get_lakebase_session(user_email="new@example.com"):
                pass

            mock_factory.create_engine.assert_awaited_once()
            assert mock_factory.user_email == "new@example.com"
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_same_token_does_not_trigger_recreation(self):
        """Test that providing the same token does not trigger create_engine."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_factory = MagicMock()
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = "same-token"
        mock_factory.user_email = None
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)
        mock_factory.create_engine = AsyncMock()

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            async with mod.get_lakebase_session(user_token="same-token"):
                pass

            mock_factory.create_engine.assert_not_awaited()
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_default_instance_name_from_the_apps_binding(self, monkeypatch):
        """With no name passed, the Apps binding (KASAL_LAKEBASE_RESOURCE) is used."""
        import src.db.lakebase_session as mod

        monkeypatch.setenv("KASAL_LAKEBASE_RESOURCE", "custom-from-env")

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = None

            with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
                mock_factory_instance = MagicMock()
                mock_factory_instance.instance_name = "custom-from-env"
                mock_factory_instance.user_token = None
                mock_factory_instance.user_email = None
                mock_factory_instance.get_session = MagicMock(
                    return_value=mock_inner_ctx
                )
                MockFactory.return_value = mock_factory_instance

                async with mod.get_lakebase_session():
                    pass

                MockFactory.assert_called_once_with(
                    "custom-from-env", user_email=None, group_id=None
                )
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_default_instance_name_fallback(self, monkeypatch):
        """With no name passed, the Apps binding names the instance (the fixture
        sets KASAL_LAKEBASE_RESOURCE=test-instance); nothing is invented."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = None

            with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
                mock_factory_instance = MagicMock()
                mock_factory_instance.instance_name = "test-instance"
                mock_factory_instance.user_token = None
                mock_factory_instance.user_email = None
                mock_factory_instance.get_session = MagicMock(
                    return_value=mock_inner_ctx
                )
                MockFactory.return_value = mock_factory_instance

                async with mod.get_lakebase_session():
                    pass

                MockFactory.assert_called_once_with(
                    "test-instance", user_email=None, group_id=None
                )
        finally:
            mod._lakebase_factory = original

    @pytest.mark.asyncio
    async def test_reuses_factory_when_instance_name_matches(self):
        """Test that the same factory is reused when instance_name matches."""
        import src.db.lakebase_session as mod

        mock_session = AsyncMock()
        mock_inner_ctx = AsyncMock()
        mock_inner_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_inner_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_factory = MagicMock()
        mock_factory.instance_name = "test-instance"
        mock_factory.user_token = None
        mock_factory.user_email = None
        mock_factory.get_session = MagicMock(return_value=mock_inner_ctx)

        original = mod._lakebase_factory
        try:
            mod._lakebase_factory = mock_factory

            with patch("src.db.lakebase_session.LakebaseSessionFactory") as MockFactory:
                async with mod.get_lakebase_session():
                    pass

                # Factory constructor should NOT be called -- existing factory reused
                MockFactory.assert_not_called()
        finally:
            mod._lakebase_factory = original
