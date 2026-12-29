"""ToolFactory.create_tool for the Jobs, Genie, AgentBricks, knowledge-search and scrape tools."""

from unittest.mock import AsyncMock, MagicMock, patch

from .support import make_factory, make_tool_info


class TestDatabricksJobsToolCreation:

    def test_creates_databricks_jobs_tool_with_group_id(self):
        f = make_factory(config={"group_id": "jobs-grp"})
        info = make_tool_info("DatabricksJobsTool", 5, config={})
        f._available_tools["DatabricksJobsTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["DatabricksJobsTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            with patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # what it returns when no auth is configured
            ):
                f.create_tool("DatabricksJobsTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("group_id") == "jobs-grp"

    def test_databricks_jobs_tool_uses_factory_token(self):
        f = make_factory(config={"group_id": "g"}, user_token="bearer-token")
        info = make_tool_info("DatabricksJobsTool", 5, config={})
        f._available_tools["DatabricksJobsTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["DatabricksJobsTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            with patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # what it returns when no auth is configured
            ):
                f.create_tool("DatabricksJobsTool")

        call_kwargs = mock_cls.call_args[1]
        # Factory user_token is passed when no config token
        assert call_kwargs.get("user_token") == "bearer-token"


class TestGenieToolSpaceIdPaths:

    def _setup_genie(self, config=None, user_token=None):
        f = make_factory(config=config or {"group_id": "grp"}, user_token=user_token)
        info = make_tool_info("GenieTool", 10, config={})
        f._available_tools["GenieTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["GenieTool"] = mock_cls
        return f, mock_cls

    def test_spaceid_from_override(self):
        f, mock_cls = self._setup_genie(user_token="tok")
        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool("GenieTool", tool_config_override={"spaceId": "space-123"})
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("tool_config", {}).get("spaceId") == "space-123"

    def test_spaceid_underscore_from_override(self):
        f, mock_cls = self._setup_genie(user_token="tok")
        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool(
                "GenieTool", tool_config_override={"space_id": "space-underscore"}
            )
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("tool_config", {}).get("spaceId") == "space-underscore"

    def test_spaceid_from_base_config(self):
        f = make_factory(config={"group_id": "g"}, user_token="tok")
        info = make_tool_info("GenieTool", 10, config={"spaceId": "base-space"})
        f._available_tools["GenieTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["GenieTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool("GenieTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("tool_config", {}).get("spaceId") == "base-space"

    def test_genie_tool_creation_exception_returns_none(self):
        f, mock_cls = self._setup_genie(user_token="tok")
        mock_cls.side_effect = Exception("creation error")

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            result = f.create_tool("GenieTool")

        assert result is None

    def test_databricks_host_from_config(self):
        f = make_factory(config={"group_id": "g"}, user_token="tok")
        info = make_tool_info(
            "GenieTool",
            10,
            config={"DATABRICKS_HOST": "https://my-host.databricks.com"},
        )
        f._available_tools["GenieTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["GenieTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool("GenieTool")

        call_kwargs = mock_cls.call_args[1]
        assert (
            call_kwargs.get("tool_config", {}).get("DATABRICKS_HOST")
            == "https://my-host.databricks.com"
        )


class TestAgentBricksToolEndpointPaths:

    def _setup_agentbricks(self, config=None, user_token=None):
        f = make_factory(config=config or {"group_id": "grp"}, user_token=user_token)
        info = make_tool_info("AgentBricksTool", 11, config={})
        f._available_tools["AgentBricksTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["AgentBricksTool"] = mock_cls
        return f, mock_cls

    def test_endpoint_name_from_override(self):
        f, mock_cls = self._setup_agentbricks(user_token="tok")
        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool(
                "AgentBricksTool", tool_config_override={"endpointName": "my-endpoint"}
            )
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("tool_config", {}).get("endpointName") == "my-endpoint"

    def test_endpoint_name_underscore_from_override(self):
        f, mock_cls = self._setup_agentbricks(user_token="tok")
        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool(
                "AgentBricksTool",
                tool_config_override={"endpoint_name": "ep-underscore"},
            )
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("tool_config", {}).get("endpointName") == "ep-underscore"

    def test_endpoint_name_from_base_config(self):
        f = make_factory(config={"group_id": "g"}, user_token="tok")
        info = make_tool_info("AgentBricksTool", 11, config={"endpointName": "base-ep"})
        f._available_tools["AgentBricksTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["AgentBricksTool"] = mock_cls

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            f.create_tool("AgentBricksTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("tool_config", {}).get("endpointName") == "base-ep"

    def test_agentbricks_creation_exception_returns_none(self):
        f, mock_cls = self._setup_agentbricks(user_token="tok")
        mock_cls.side_effect = Exception("creation error")

        with patch("src.utils.user_context.UserContext") as mock_ctx:
            mock_ctx.get_user_token.return_value = None
            mock_ctx.get_group_context.return_value = None
            result = f.create_tool("AgentBricksTool")

        assert result is None


class TestDatabricksKnowledgeSearchToolCreation:

    def test_creates_knowledge_search_tool_with_mock(self):
        """DatabricksKnowledgeSearchTool is called directly (not via tool_class), patch the module-level name."""
        f = make_factory(config={"group_id": "search-grp"}, user_token="search-token")
        info = make_tool_info("DatabricksKnowledgeSearchTool", 20, config={})
        f._available_tools["DatabricksKnowledgeSearchTool"] = info
        mock_tool_instance = MagicMock()
        mock_cls = MagicMock(return_value=mock_tool_instance)
        f._tool_implementations["DatabricksKnowledgeSearchTool"] = mock_cls

        with patch(
            "src.services.tools.tool_factory.DatabricksKnowledgeSearchTool",
            mock_cls,
        ):
            with patch.object(f, "_run_in_new_loop", return_value=(True, "ok")):
                result = f.create_tool("DatabricksKnowledgeSearchTool")

        assert result is mock_tool_instance
        assert mock_cls.called

    def test_knowledge_search_passes_group_id(self):
        f = make_factory(config={"group_id": "ks-group"}, user_token="ks-token")
        info = make_tool_info("DatabricksKnowledgeSearchTool", 20, config={})
        f._available_tools["DatabricksKnowledgeSearchTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["DatabricksKnowledgeSearchTool"] = mock_cls

        with patch(
            "src.services.tools.tool_factory.DatabricksKnowledgeSearchTool",
            mock_cls,
        ):
            with patch.object(f, "_run_in_new_loop", return_value=(True, "ok")):
                f.create_tool("DatabricksKnowledgeSearchTool")

        call_kwargs = mock_cls.call_args.kwargs
        assert call_kwargs.get("group_id") == "ks-group"


class TestScrapeWebsiteToolCreation:

    def test_creates_with_result_as_answer(self):
        f = make_factory()
        info = make_tool_info("ScrapeWebsiteTool", 50, config={})
        f._available_tools["ScrapeWebsiteTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls

        f.create_tool("ScrapeWebsiteTool", result_as_answer=True)

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("result_as_answer") is True

    def test_creates_with_config_from_base(self):
        f = make_factory()
        info = make_tool_info(
            "ScrapeWebsiteTool", 50, config={"website_url": "https://example.com"}
        )
        f._available_tools["ScrapeWebsiteTool"] = info
        mock_cls = MagicMock(return_value=MagicMock())
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls

        f.create_tool("ScrapeWebsiteTool")

        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("website_url") == "https://example.com"

    def test_generic_tool_exception_returns_none(self):
        f = make_factory()
        info = make_tool_info("ScrapeWebsiteTool", 50, config={})
        f._available_tools["ScrapeWebsiteTool"] = info
        mock_cls = MagicMock(side_effect=Exception("init error"))
        f._tool_implementations["ScrapeWebsiteTool"] = mock_cls

        result = f.create_tool("ScrapeWebsiteTool")
        assert result is None
