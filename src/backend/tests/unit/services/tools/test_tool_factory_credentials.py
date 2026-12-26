"""The credentials and workspace host the factory hands the Databricks tools.

Three bugs, one test class each:

* GenieTool without an OBO token: with an ApiKeysService present, the factory
  fetched DATABRICKS_API_KEY and then dropped it (only the no-service branch
  assigned the key it read), so Genie was built with no key.
* DatabricksJobsTool's host lookup read the Databricks configuration with no
  group, which is the row of no tenant (or another tenant's), not the run's.
* A process that never registered the auth store got tools built as if no
  credential existed; ``AuthStoreNotRegistered`` must fail the build loudly.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.tools.tool_factory import ToolFactory
from src.utils.auth_store import AuthStoreNotRegistered

NO_AUTH = {"new_callable": AsyncMock, "return_value": None}


def _factory(title, tool_id, tool_config=None, api_keys_service=None, group="grp-1"):
    config = {"group_id": group} if group else {}
    factory = ToolFactory(config=config, api_keys_service=api_keys_service)
    info = MagicMock(title=title, id=tool_id, config=tool_config or {})
    factory._available_tools[title] = info
    tool_class = MagicMock(return_value=MagicMock())
    factory._tool_implementations[title] = tool_class
    return factory, tool_class


class TestGenieStoredPat:
    def _create(self, factory):
        with (
            patch("src.utils.user_context.UserContext") as user_context,
            patch("src.utils.databricks_auth.get_auth_context", **NO_AUTH),
            patch.object(
                factory,
                "_get_api_key_async",
                new_callable=AsyncMock,
                return_value="stored-pat",
            ),
        ):
            user_context.get_user_token.return_value = None
            user_context.get_group_context.return_value = None
            return factory.create_tool("GenieTool")

    def test_reaches_genie_with_an_api_keys_service(self):
        factory, tool_class = _factory(
            "GenieTool", 10, {"spaceId": "space-1"}, api_keys_service=MagicMock()
        )
        assert self._create(factory) is not None
        config = tool_class.call_args.kwargs["tool_config"]
        assert config["DATABRICKS_API_KEY"] == "stored-pat"
        assert config["spaceId"] == "space-1"
        assert tool_class.call_args.kwargs["group_id"] == "grp-1"

    def test_reaches_genie_without_an_api_keys_service(self):
        factory, tool_class = _factory("GenieTool", 10, {"spaceId": "space-1"})
        assert self._create(factory) is not None
        config = tool_class.call_args.kwargs["tool_config"]
        assert config["DATABRICKS_API_KEY"] == "stored-pat"

    def test_an_obo_token_means_no_pat_is_read(self):
        factory, tool_class = _factory(
            "GenieTool", 10, {"spaceId": "space-1"}, api_keys_service=MagicMock()
        )
        factory.user_token = "obo-token"
        with patch.object(
            factory, "_get_api_key_async", new_callable=AsyncMock
        ) as read:
            factory.create_tool("GenieTool")
        read.assert_not_awaited()
        assert "DATABRICKS_API_KEY" not in tool_class.call_args.kwargs["tool_config"]
        assert tool_class.call_args.kwargs["user_token"] == "obo-token"


class TestJobsHostFromTheRunsGroup:
    def _create(self, factory, workspace_url):
        config = MagicMock(workspace_url=workspace_url)
        with (
            patch("src.utils.user_context.UserContext") as user_context,
            patch("src.utils.databricks_auth.get_auth_context", **NO_AUTH),
            patch(
                "src.services.databricks.workspace.config_provider."
                "DatabricksConfigProvider.get",
                new_callable=AsyncMock,
                return_value=config,
            ) as lookup,
        ):
            user_context.get_user_token.return_value = None
            factory.create_tool("DatabricksJobsTool")
        return lookup

    def test_the_host_is_read_for_the_runs_group(self):
        factory, tool_class = _factory("DatabricksJobsTool", 5)
        lookup = self._create(factory, "workspace.example.com/")
        lookup.assert_awaited_once_with(group_id="grp-1")
        kwargs = tool_class.call_args.kwargs
        assert kwargs["databricks_host"] == "https://workspace.example.com"
        assert (
            kwargs["tool_config"]["DATABRICKS_HOST"] == "https://workspace.example.com"
        )

    def test_without_a_group_no_configuration_is_read(self):
        """With no group the provider reads the row of no group, another tenant's."""
        factory, tool_class = _factory("DatabricksJobsTool", 5, group=None)
        lookup = self._create(factory, "https://other-tenant.example.com")
        lookup.assert_not_awaited()
        assert tool_class.call_args.kwargs["databricks_host"] is None


@pytest.mark.parametrize("title", ["DatabricksJobsTool", "GenieTool"])
def test_an_unregistered_auth_store_fails_the_build(title):
    factory, tool_class = _factory(title, 5)
    with (
        patch("src.utils.user_context.UserContext") as user_context,
        patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            side_effect=AuthStoreNotRegistered("register_service_auth_store()"),
        ),
    ):
        user_context.get_user_token.return_value = None
        user_context.get_group_context.return_value = None
        with pytest.raises(AuthStoreNotRegistered):
            factory.create_tool(title)
    tool_class.assert_not_called()
