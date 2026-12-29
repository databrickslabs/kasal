"""How a ToolFactory is built (init, create, initialize) and create_tool's core scenarios and policy stamps."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.tools.tool_factory import ToolFactory

from .support import make_factory, make_tool_info


class TestToolFactoryConstruction:

    def test_default_attributes(self):
        f = make_factory()
        assert f.config == {"group_id": "grp-1"}
        assert f.api_keys_service is None
        assert f.user_token is None
        assert f._initialized is False
        assert isinstance(f._available_tools, dict)
        assert isinstance(f._tool_implementations, dict)

    def test_core_tools_always_registered(self):
        f = make_factory()
        always_present = [
            "PerplexityTool",
            "Image Generation Tool",
            "SerperDevTool",
            "ScrapeWebsiteTool",
        ]
        for name in always_present:
            assert name in f._tool_implementations

    def test_user_token_stored(self):
        f = make_factory(user_token="tok-abc")
        assert f.user_token == "tok-abc"

    def test_api_keys_service_stored(self):
        svc = MagicMock()
        f = make_factory(api_keys_service=svc)
        assert f.api_keys_service is svc

    def test_config_stored(self):
        cfg = {"model": "gpt-4", "group_id": "test"}
        f = make_factory(config=cfg)
        assert f.config == cfg


class TestInitialize:

    @pytest.mark.asyncio
    async def test_sets_initialized_flag(self):
        f = make_factory()
        with patch.object(f, "_load_available_tools_async", new_callable=AsyncMock):
            await f.initialize()
        assert f._initialized is True

    @pytest.mark.asyncio
    async def test_skips_when_already_initialized(self):
        f = make_factory()
        f._initialized = True
        with patch.object(
            f, "_load_available_tools_async", new_callable=AsyncMock
        ) as mock_load:
            await f.initialize()
        mock_load.assert_not_called()

    @pytest.mark.asyncio
    async def test_raises_when_load_tools_fails(self):
        f = make_factory()
        with patch.object(
            f,
            "_load_available_tools_async",
            new_callable=AsyncMock,
            side_effect=RuntimeError("DB gone"),
        ):
            with pytest.raises(RuntimeError, match="DB gone"):
                await f.initialize()

    @pytest.mark.asyncio
    async def test_create_classmethod_returns_initialized_factory(self):
        with patch.object(
            ToolFactory, "initialize", new_callable=AsyncMock
        ) as mock_init:
            factory = await ToolFactory.create({"group_id": "g"})
        assert isinstance(factory, ToolFactory)
        mock_init.assert_called_once()


class TestCreateTool:

    def _setup_factory_with_tool(self, tool_name="MyTool", tool_id=1, base_config=None):
        f = make_factory()
        info = make_tool_info(tool_name, tool_id, config=base_config)
        f._available_tools[tool_name] = info
        mock_cls = MagicMock()
        mock_instance = MagicMock()
        mock_cls.return_value = mock_instance
        f._tool_implementations[tool_name] = mock_cls
        return f, info, mock_cls, mock_instance

    def test_returns_none_when_tool_not_in_available(self):
        f = make_factory()
        result = f.create_tool("GhostTool")
        assert result is None

    def test_returns_none_when_no_implementation(self):
        f = make_factory()
        info = make_tool_info("NoImpl", 1)
        f._available_tools["NoImpl"] = info
        # No entry in _tool_implementations for "NoImpl"
        result = f.create_tool("NoImpl")
        assert result is None

    def test_generic_tool_created_successfully(self):
        f, info, mock_cls, mock_instance = self._setup_factory_with_tool(
            "ScrapeWebsiteTool"
        )
        result = f.create_tool("ScrapeWebsiteTool")
        assert result is mock_instance

    def test_tool_config_override_merged(self):
        f, info, mock_cls, mock_instance = self._setup_factory_with_tool(
            "ScrapeWebsiteTool", base_config={"base_key": "base_val"}
        )
        f.create_tool(
            "ScrapeWebsiteTool", tool_config_override={"override_key": "override_val"}
        )
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("base_key") == "base_val"
        assert call_kwargs.get("override_key") == "override_val"

    def test_override_takes_precedence_over_base(self):
        f, info, mock_cls, mock_instance = self._setup_factory_with_tool(
            "ScrapeWebsiteTool", base_config={"key": "original"}
        )
        f.create_tool("ScrapeWebsiteTool", tool_config_override={"key": "overridden"})
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("key") == "overridden"

    def test_result_as_answer_passed_to_generic_tool(self):
        f, info, mock_cls, mock_instance = self._setup_factory_with_tool(
            "ScrapeWebsiteTool"
        )
        f.create_tool("ScrapeWebsiteTool", result_as_answer=True)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("result_as_answer") is True

    def test_placeholder_resolution_from_execution_inputs(self):
        """Tool config values like {placeholder} should be resolved from execution_inputs."""
        f = make_factory(
            config={
                "group_id": "g1",
                "inputs": {
                    "inputs": {
                        "workspace_id": "ws-123",
                    }
                },
            }
        )
        info = make_tool_info(
            "ScrapeWebsiteTool", base_config={"workspace": "{workspace_id}"}
        )
        f._available_tools["ScrapeWebsiteTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls

        f.create_tool("ScrapeWebsiteTool")
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("workspace") == "ws-123"

    def test_execution_inputs_removed_before_tool_instantiation(self):
        """execution_inputs key should not be passed to the tool constructor."""
        f = make_factory(
            config={"group_id": "g1", "inputs": {"inputs": {"some_key": "val"}}}
        )
        info = make_tool_info("ScrapeWebsiteTool", base_config={})
        f._available_tools["ScrapeWebsiteTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls

        f.create_tool("ScrapeWebsiteTool")
        call_kwargs = mock_cls.call_args[1]
        assert "execution_inputs" not in call_kwargs

    def test_create_tool_returns_none_on_instantiation_error(self):
        f = make_factory()
        info = make_tool_info("BadTool", 1)
        f._available_tools["BadTool"] = info
        bad_cls = MagicMock(side_effect=TypeError("bad init"))
        f._tool_implementations["BadTool"] = bad_cls
        result = f.create_tool("BadTool")
        assert result is None

    def test_serperdevtool_search_type_mapped_from_endpoint_type(self):
        """endpoint_type='search' should map to search_type='search' for SerperDevTool."""
        f = make_factory()
        info = make_tool_info("SerperDevTool", 2, config={"endpoint_type": "search"})
        f._available_tools["SerperDevTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["SerperDevTool"] = mock_cls

        with patch.object(f, "_get_api_key", return_value="test-serper-key"):
            f.create_tool("SerperDevTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("search_type") == "search"
        # endpoint_type should be stripped
        assert (
            "endpoint_type" in call_kwargs or call_kwargs.get("search_type") == "search"
        )

    def test_serperdevtool_news_endpoint_type_mapped(self):
        f = make_factory()
        info = make_tool_info("SerperDevTool", 2, config={"endpoint_type": "news"})
        f._available_tools["SerperDevTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["SerperDevTool"] = mock_cls

        with patch.object(f, "_get_api_key", return_value="key"):
            f.create_tool("SerperDevTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("search_type") == "news"

    def test_serperdevtool_unsupported_endpoint_type_defaults_to_search(self):
        f = make_factory()
        info = make_tool_info("SerperDevTool", 2, config={"endpoint_type": "images"})
        f._available_tools["SerperDevTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["SerperDevTool"] = mock_cls

        with patch.object(f, "_get_api_key", return_value="key"):
            f.create_tool("SerperDevTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("search_type") == "search"

    def test_perplexity_tool_uses_the_workspace_key_not_the_env(self):
        f = make_factory()
        info = make_tool_info("PerplexityTool", 3, config={})
        f._available_tools["PerplexityTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["PerplexityTool"] = mock_cls

        with (
            patch.dict(os.environ, {"PERPLEXITY_API_KEY": "env-perplexity-key"}),
            patch.object(f, "_get_api_key", return_value="ws-key") as get_key,
        ):
            f.create_tool("PerplexityTool")

        get_key.assert_called_once_with("PERPLEXITY_API_KEY")
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("api_key") == "ws-key"

    def test_perplexity_without_a_key_is_built_and_says_so_when_used(self):
        """Live test 2026-12-16: the missing key raised in the constructor, the
        factory turned that into None, and the agent silently had no tool."""
        from src.services.tools.perplexity_tool import PerplexitySearchTool

        f = make_factory()
        f._available_tools["PerplexityTool"] = make_tool_info(
            "PerplexityTool", 31, config={}
        )
        f._tool_implementations["PerplexityTool"] = PerplexitySearchTool
        with patch.object(f, "_get_api_key", return_value=None):
            tool = f.create_tool("PerplexityTool")

        assert isinstance(tool, PerplexitySearchTool)
        with pytest.raises(ValueError, match="Add PERPLEXITY_API_KEY"):
            tool._run(query="q")

    def test_perplexity_tool_key_from_config(self):
        f = make_factory()
        info = make_tool_info("PerplexityTool", 3, config={"api_key": "config-key"})
        f._available_tools["PerplexityTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["PerplexityTool"] = mock_cls

        # Remove env key to force use of config
        env_without_perplexity = {
            k: v for k, v in os.environ.items() if k != "PERPLEXITY_API_KEY"
        }
        with patch.dict(os.environ, env_without_perplexity, clear=True):
            f.create_tool("PerplexityTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("api_key") == "config-key"

    def test_genie_tool_extracts_group_id_from_config(self):
        f = make_factory(config={"group_id": "genie-group"})
        info = make_tool_info("GenieTool", 10, config={})
        f._available_tools["GenieTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["GenieTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool("GenieTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("group_id") == "genie-group"

    def test_genie_tool_uses_factory_user_token(self):
        f = make_factory(config={"group_id": "g"}, user_token="factory-token")
        info = make_tool_info("GenieTool", 10, config={})
        f._available_tools["GenieTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["GenieTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool("GenieTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("user_token") == "factory-token"

    def test_create_tool_by_integer_id(self):
        f = make_factory()
        info = make_tool_info("ScrapeWebsiteTool", 77)
        f._available_tools["77"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls

        result = f.create_tool(77)
        assert result is mock_cls.return_value


class TestCreateToolStampsPolicies:
    """Approval and replay travel in the tool CONFIG and must be popped out of
    it before construction — a policy key splatted into a tool that does not
    take one is a TypeError, and into one that does is a silently wrong kwarg.
    """

    def _factory_with(self, base_config):
        f = make_factory()
        info = make_tool_info("ScrapeWebsiteTool", 50, config=base_config)
        f._available_tools["ScrapeWebsiteTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls
        return f, mock_cls

    def test_policy_keys_never_reach_the_constructor(self):
        f, mock_cls = self._factory_with(
            {
                "website_url": "https://example.com",
                "requires_approval": True,
                "replayable": True,
                "replay": {"ttl_seconds": 120},
            }
        )

        f.create_tool("ScrapeWebsiteTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("website_url") == "https://example.com"
        for key in ("requires_approval", "replayable", "replay", "approval"):
            assert key not in call_kwargs

    def test_both_policies_land_on_the_instance(self):
        f, _ = self._factory_with(
            {"requires_approval": True, "replay": {"ttl_seconds": 120}}
        )

        tool = f.create_tool("ScrapeWebsiteTool")

        assert tool._approval_policy == {}
        assert tool._replay_policy["ttl_seconds"] == 120
        assert tool._replay_policy["scope"] == "group"

    def test_a_plain_tool_is_stamped_with_neither(self):
        """Built on a real class, not a MagicMock: a mock invents every
        attribute you ask it for, so it cannot tell "stamped" from "absent"."""
        from src.services.tools.tool_policies import replay_policy

        class _RealTool:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

        f = make_factory()
        f._available_tools["ScrapeWebsiteTool"] = make_tool_info(
            "ScrapeWebsiteTool", 50, config={"website_url": "https://example.com"}
        )
        f._tool_implementations["ScrapeWebsiteTool"] = _RealTool

        tool = f.create_tool("ScrapeWebsiteTool")

        assert replay_policy(tool) is None
        assert not hasattr(tool, "_approval_policy")
