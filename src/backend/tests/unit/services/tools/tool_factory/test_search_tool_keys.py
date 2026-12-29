"""API keys for the Perplexity, Serper and Genie tools, and the import fallback."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

from .support import make_factory, mock_tool_cls, tool_info


class TestPerplexityToolWithApiKeysService:

    def test_perplexity_uses_api_keys_service_in_sync_context(self):
        """PerplexityTool uses api_keys_service in sync (no running loop) context."""
        mock_svc = MagicMock()
        f = make_factory(api_keys_service=mock_svc)

        info = tool_info("PerplexityTool", 3, {})
        f._available_tools["PerplexityTool"] = info
        mock_cls = mock_tool_cls()
        f._tool_implementations["PerplexityTool"] = mock_cls

        # No PERPLEXITY_API_KEY in env, no api_key in config -> tries service
        env_without_perplexity = {
            k: v for k, v in os.environ.items() if k != "PERPLEXITY_API_KEY"
        }
        with (
            patch.dict(os.environ, env_without_perplexity, clear=True),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(
                f,
                "_get_api_key_async",
                new_callable=AsyncMock,
                return_value="service-key",
            ),
        ):
            result = f.create_tool("PerplexityTool")

        assert result is not None


class TestSerperDevToolWithApiKeysService:

    def test_serper_uses_api_keys_service_in_sync_context(self):
        """SerperDevTool uses api_keys_service in sync context."""
        mock_svc = MagicMock()
        f = make_factory(api_keys_service=mock_svc)

        info = tool_info("SerperDevTool", 2, {})
        f._available_tools["SerperDevTool"] = info
        mock_cls = mock_tool_cls()
        f._tool_implementations["SerperDevTool"] = mock_cls

        env_without_serper = {
            k: v for k, v in os.environ.items() if k != "SERPER_API_KEY"
        }
        with (
            patch.dict(os.environ, env_without_serper, clear=True),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(
                f,
                "_get_api_key_async",
                new_callable=AsyncMock,
                return_value="serper-key",
            ),
        ):
            result = f.create_tool("SerperDevTool")

        assert result is not None


class TestGenieToolApiKeyPaths:

    def _setup_genie_no_user_token(self, config=None):
        f = make_factory(config=config or {"group_id": "g"}, user_token=None)
        info = tool_info("GenieTool", 10, {})
        f._available_tools["GenieTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["GenieTool"] = cls
        return f, cls

    def test_genie_tool_no_oauth_uses_api_key(self):
        """GenieTool without user_token tries API key lookup."""
        f, cls = self._setup_genie_no_user_token()

        with (
            patch("src.utils.user_context.UserContext") as mock_ctx,
            patch("src.utils.databricks_auth.get_auth_context") as mock_auth_ctx,
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
        ):
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            auth_ctx = MagicMock()
            auth_ctx.token = "unified-token"
            auth_ctx.workspace_url = "https://my.databricks.com"
            mock_auth_ctx.return_value = auth_ctx
            # Make asyncio.run work
            with patch("asyncio.run", return_value=auth_ctx):
                result = f.create_tool("GenieTool")

        assert result is not None

    def test_genie_tool_uses_workspace_url_from_unified_auth(self):
        """GenieTool gets DATABRICKS_HOST from unified auth."""
        f, cls = self._setup_genie_no_user_token()

        with (
            patch("src.utils.user_context.UserContext") as mock_ctx,
            patch("src.utils.databricks_auth.get_auth_context"),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
        ):
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            auth_obj = MagicMock()
            auth_obj.token = None
            auth_obj.workspace_url = "https://host.databricks.com"
            with patch("asyncio.run", return_value=auth_obj):
                result = f.create_tool("GenieTool")

        assert result is not None


class TestPerplexityFallbackPath:

    def test_perplexity_no_service_no_env_uses_direct_key_method_no_loop(self):
        """PerplexityTool fallback when no service and no env key in non-async context."""
        # No api_keys_service, in non-async context, gets key via _get_api_key
        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"group_id": "g"}, api_keys_service=None)

        info = tool_info("PerplexityTool", 3, {})
        f._available_tools["PerplexityTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["PerplexityTool"] = cls

        env_without_perplexity = {
            k: v for k, v in os.environ.items() if k != "PERPLEXITY_API_KEY"
        }
        with (
            patch.dict(os.environ, env_without_perplexity, clear=True),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(f, "_get_api_key", return_value="direct-key"),
        ):
            f.create_tool("PerplexityTool")

        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("api_key") == "direct-key"

    def test_perplexity_no_service_no_env_no_db_key(self):
        """PerplexityTool when no key anywhere creates tool with empty api_key."""
        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"group_id": "g"}, api_keys_service=None)

        info = tool_info("PerplexityTool", 3, {})
        f._available_tools["PerplexityTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["PerplexityTool"] = cls

        env_without_perplexity = {
            k: v for k, v in os.environ.items() if k != "PERPLEXITY_API_KEY"
        }
        with (
            patch.dict(os.environ, env_without_perplexity, clear=True),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(f, "_get_api_key", return_value=None),
        ):
            result = f.create_tool("PerplexityTool")

        # Tool created even without key
        assert result is not None


class TestSerperFallbackPath:

    def test_serper_no_service_no_env_uses_direct_key(self):
        """SerperDevTool fallback when no service and no env key."""
        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"group_id": "g"}, api_keys_service=None)

        info = tool_info("SerperDevTool", 2, {})
        f._available_tools["SerperDevTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["SerperDevTool"] = cls

        env_without_serper = {
            k: v for k, v in os.environ.items() if k != "SERPER_API_KEY"
        }
        with (
            patch.dict(os.environ, env_without_serper, clear=True),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(f, "_get_api_key", return_value="serper-direct"),
        ):
            f.create_tool("SerperDevTool")

        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("api_key") == "serper-direct"


class TestImportFallbackCoverage:
    """Covers the import-time ``except ImportError`` fallbacks (optional_tools,
    re-exported by tool_factory)."""

    def test_perplexity_import_fallback_sets_none(self):
        """When PerplexitySearchTool cannot be imported, the name falls back to None.

        This executes tool_factory's source into a SEPARATE, throwaway module
        object with the perplexity module poisoned. The real
        sys.modules["src.services.tools.tool_factory"] entry is never created,
        replaced, deleted or reloaded — which is the whole point:

        - The original version of this test did ``del sys.modules[...]`` with no
          restore, and its body was ``assert True``. The next test that patched a
          name on tool_factory then imported a SECOND, distinct module object and
          patched that one, while the already-imported ToolFactory kept resolving
          against the first — so the patch silently did nothing and a real tool
          got constructed. It only ever passed because it happened to sort after
          its victim.
        - Reloading in place is no good either: tool_factory is imported lazily,
          so it is simply absent from sys.modules on any run that reaches this
          test first.

        The probe is given a dotted name under src.services.tools so that
        ``__package__`` resolves and the module's relative imports still work.
        """
        import importlib.util
        import sys

        # The fallbacks live in optional_tools (tool_factory re-exports the names).
        origin = importlib.util.find_spec("src.services.tools.optional_tools").origin
        spec = importlib.util.spec_from_file_location(
            "src.services.tools._tool_factory_fallback_probe", origin
        )
        probe = importlib.util.module_from_spec(spec)

        perplexity_name = "src.services.tools.perplexity_tool"
        sentinel = object()
        original = sys.modules.get(perplexity_name, sentinel)
        try:
            # A None entry in sys.modules makes `import` raise ImportError.
            sys.modules[perplexity_name] = None
            spec.loader.exec_module(probe)
        finally:
            if original is sentinel:
                sys.modules.pop(perplexity_name, None)
            else:
                sys.modules[perplexity_name] = original

        assert probe.PerplexitySearchTool is None
        # The probe never displaced the real module.
        assert "src.services.tools._tool_factory_fallback_probe" not in sys.modules
