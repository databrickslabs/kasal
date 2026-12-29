"""ToolFactory API-key lookups and the sync/async tool-loading paths."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_factory


class TestSyncLoadAvailableTools:

    def test_sync_load_in_non_async_context(self):
        """_sync_load_available_tools runs in no event loop context."""
        f = make_factory()
        with patch.object(f, "_load_available_tools_async", new_callable=AsyncMock):
            # Should not raise even if not in async context
            f._sync_load_available_tools()

    def test_sync_load_handles_exception(self):
        """_sync_load_available_tools handles failures without raising."""
        f = make_factory()
        with patch.object(
            f,
            "_load_available_tools_async",
            new_callable=AsyncMock,
            side_effect=Exception("fail"),
        ):
            # Should not propagate
            f._sync_load_available_tools()


class TestGetApiKeySync:

    def test_get_api_key_not_in_event_loop(self):
        """_get_api_key in non-async context runs new event loop."""
        f = make_factory()
        with patch.object(
            f, "_get_api_key_async", new_callable=AsyncMock, return_value="sync-key"
        ):
            result = f._get_api_key("MY_KEY")
        assert result == "sync-key"

    def test_get_api_key_returns_none_on_exception(self):
        """_get_api_key returns None on exception."""
        f = make_factory()
        with patch.object(
            f,
            "_get_api_key_async",
            new_callable=AsyncMock,
            side_effect=Exception("db error"),
        ):
            result = f._get_api_key("MY_KEY")
        assert result is None


class TestInitializeWithApiKeysService:

    @pytest.mark.asyncio
    async def test_initialize_reads_no_keys_and_writes_none_to_env(self):
        """initialize() no longer pre-loads keys into os.environ (shared by all
        workspaces); each tool receives its workspace key at construction."""
        mock_svc = MagicMock()
        mock_svc.find_by_name = AsyncMock()
        f = make_factory(api_keys_service=mock_svc)
        before = dict(os.environ)

        with patch.object(f, "_load_available_tools_async", new_callable=AsyncMock):
            await f.initialize()

        assert f._initialized is True
        mock_svc.find_by_name.assert_not_awaited()
        assert dict(os.environ) == before


class TestLoadAvailableToolsAsync:

    @pytest.mark.asyncio
    async def test_loads_tools_populates_available_tools(self):
        """_load_available_tools_async populates _available_tools from service."""
        f = make_factory(config={"group_id": "grp-1"})

        mock_tool = MagicMock()
        mock_tool.id = 1
        mock_tool.title = "TestTool"
        mock_response = MagicMock()
        mock_response.tools = [mock_tool]

        mock_svc_instance = MagicMock()
        mock_svc_instance.get_enabled_tools_for_group = AsyncMock(
            return_value=mock_response
        )

        with (
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
            patch("src.services.tools.tool_service.ToolService") as mock_svc_cls,
        ):
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)
            mock_svc_cls.return_value = mock_svc_instance

            await f._load_available_tools_async()

        assert "TestTool" in f._available_tools
        assert "1" in f._available_tools

    @pytest.mark.asyncio
    async def test_loads_tools_without_group_id_uses_get_all(self):
        """_load_available_tools_async calls get_all_tools when no group_id."""
        # Use ToolFactory directly to avoid the _make_factory helper that defaults group_id
        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"no_group": "yes"})  # dict without group_id key

        mock_tool = MagicMock()
        mock_tool.id = 5
        mock_tool.title = "AllTool"
        mock_response = MagicMock()
        mock_response.tools = [mock_tool]

        mock_svc_instance = MagicMock()
        mock_svc_instance.get_all_tools = AsyncMock(return_value=mock_response)

        with (
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
            patch("src.services.tools.tool_service.ToolService") as mock_svc_cls,
        ):
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)
            mock_svc_cls.return_value = mock_svc_instance

            await f._load_available_tools_async()

        assert "AllTool" in f._available_tools

    @pytest.mark.asyncio
    async def test_load_available_tools_handles_exception(self):
        """_load_available_tools_async handles exceptions gracefully."""
        f = make_factory()

        with patch(
            "src.db.session.routed_scoped_session", side_effect=Exception("DB error")
        ):
            # Should not raise
            await f._load_available_tools_async()

        # Available tools stays empty
        assert f._available_tools == {}


class TestGetApiKeySyncWithRunningLoop:

    def test_get_api_key_runs_through_the_context_bridge(self):
        """_get_api_key runs the async lookup via run_async_with_context."""
        f = make_factory()

        def _drive(coro):
            coro.close()
            return "bridged-key"

        with patch(
            "src.services.tools.async_bridge.run_async_with_context",
            side_effect=_drive,
        ) as bridge:
            result = f._get_api_key("SOME_KEY")
        assert result == "bridged-key"
        bridge.assert_called_once()


class TestGetApiKeyAsyncNotFound:

    @pytest.mark.asyncio
    async def test_returns_none_when_key_not_found_via_service(self):
        """Returns None when api_keys_service returns None for key."""
        mock_svc = AsyncMock()
        mock_svc.find_by_name = AsyncMock(return_value=None)

        f = make_factory(api_keys_service=mock_svc)
        result = await f._get_api_key_async("NONEXISTENT_KEY")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_key_has_no_encrypted_value(self):
        """Returns None when key object has no encrypted_value."""
        mock_svc = AsyncMock()
        key_obj = MagicMock()
        key_obj.encrypted_value = None
        mock_svc.find_by_name = AsyncMock(return_value=key_obj)

        f = make_factory(api_keys_service=mock_svc)
        result = await f._get_api_key_async("EMPTY_KEY")
        assert result is None

    @pytest.mark.asyncio
    async def test_group_id_from_api_keys_service_attribute(self):
        """Falls back to api_keys_service.group_id when not in config."""
        mock_svc = AsyncMock()
        mock_svc.group_id = "service-grp"
        mock_svc.find_by_name = AsyncMock(side_effect=Exception("fallthrough"))

        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"no_group": True}, api_keys_service=mock_svc)

        with patch(
            "src.db.loop_operations.execute_db_operation_smart",
            new_callable=AsyncMock,
            return_value="fresh-key",
        ):
            result = await f._get_api_key_async("FRESH_KEY")

        assert result == "fresh-key"

    @pytest.mark.asyncio
    async def test_fallback_uses_router_aware_helper_not_local_engine(self):
        """REGRESSION: the key lookup must go through execute_db_operation_smart.

        execute_db_operation_with_fresh_engine is pinned to the LOCAL engine (it
        imports nullpool_engine from db.session directly, with no
        is_lakebase_enabled() check). When Lakebase is enabled it therefore reads
        a database that holds no apikey rows, and the miss is silent: the tool
        reports "API key is required. Please configure it in the API Keys
        settings." for a key that IS configured. Verified live — a Perplexity key
        sat in Lakebase while six consecutive runs failed to find it.
        """
        mock_svc = AsyncMock()
        mock_svc.group_id = "grp"
        # Force the primary path to fail so the fallback is what answers.
        mock_svc.find_by_name = AsyncMock(side_effect=Exception("primary down"))

        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"group_id": "grp"}, api_keys_service=mock_svc)

        with (
            patch(
                "src.db.loop_operations.execute_db_operation_smart",
                new_callable=AsyncMock,
                return_value="router-key",
            ) as smart,
            patch(
                "src.db.loop_operations.execute_db_operation_with_fresh_engine",
                new_callable=AsyncMock,
                return_value="local-key",
            ) as local_only,
        ):
            result = await f._get_api_key_async("PERPLEXITY_API_KEY")

        assert result == "router-key"
        smart.assert_awaited_once()
        local_only.assert_not_awaited()


class TestSyncLoadWithApiKeysPreloading:

    def test_sync_load_never_writes_keys_into_the_environment(self):
        """Keys are passed to each tool explicitly; the shared env is untouched."""
        mock_svc = MagicMock()
        f = make_factory(api_keys_service=mock_svc)
        names = ("SERPER_API_KEY", "PERPLEXITY_API_KEY", "OPENAI_API_KEY")
        clean = {k: v for k, v in os.environ.items() if k not in names}

        with patch.dict(os.environ, clean, clear=True):
            with (
                patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
                patch.object(f, "_load_available_tools_async", new_callable=AsyncMock),
                patch.object(
                    f,
                    "_get_api_key_async",
                    new_callable=AsyncMock,
                    return_value="found-key",
                ) as get_key,
            ):
                f._sync_load_available_tools()
            assert not any(n in os.environ for n in names)
        get_key.assert_not_awaited()

    def test_sync_load_handles_key_loading_exception(self):
        """_sync_load_available_tools handles exception during key loading."""
        mock_svc = MagicMock()
        f = make_factory(api_keys_service=mock_svc)

        with (
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(f, "_load_available_tools_async", new_callable=AsyncMock),
            patch.object(
                f,
                "_get_api_key_async",
                new_callable=AsyncMock,
                side_effect=Exception("key error"),
            ),
        ):
            # Should not raise
            f._sync_load_available_tools()
