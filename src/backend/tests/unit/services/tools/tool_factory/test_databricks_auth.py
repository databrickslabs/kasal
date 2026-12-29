"""ToolFactory Databricks auth validation and the Jobs tool's auth paths."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils.auth_store import AuthStoreNotRegistered

from .support import make_factory, mock_tool_cls, tool_info


class TestValidateDatabricksAuthExtended:

    @pytest.mark.asyncio
    async def test_returns_true_when_config_has_auth_method(self):
        """Returns (True, msg) when DB config has auth method configured."""
        f = make_factory(config={"group_id": "g1"})

        mock_config = MagicMock()
        mock_config.workspace_url = "https://example.databricks.com"
        mock_config.api_key = "dapi-key"
        mock_config.client_id = None
        mock_config.oauth_enabled = False

        mock_svc = MagicMock()
        mock_svc.get_databricks_config = AsyncMock(return_value=mock_config)

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # its contract: no credential is None, never a raise
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=mock_svc,
            ),
        ):
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

            valid, msg = await f._validate_databricks_auth()

        assert valid is True

    @pytest.mark.asyncio
    async def test_returns_false_when_config_has_no_auth(self):
        """Returns (False, msg) when DB config has no auth method."""
        f = make_factory(config={"group_id": "g1"})

        mock_config = MagicMock()
        mock_config.workspace_url = "https://example.databricks.com"
        mock_config.api_key = None
        mock_config.client_id = None
        mock_config.oauth_enabled = False

        mock_svc = MagicMock()
        mock_svc.get_databricks_config = AsyncMock(return_value=mock_config)

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # its contract: no credential is None, never a raise
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=mock_svc,
            ),
        ):
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

            valid, msg = await f._validate_databricks_auth()

        assert valid is False
        assert "No authentication" in msg

    @pytest.mark.asyncio
    async def test_returns_false_when_no_config_found(self):
        """Returns (False, msg) when no Databricks config in DB."""
        f = make_factory(config={"group_id": "g1"})

        mock_svc = MagicMock()
        mock_svc.get_databricks_config = AsyncMock(return_value=None)

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # its contract: no credential is None, never a raise
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=mock_svc,
            ),
        ):
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

            valid, msg = await f._validate_databricks_auth()

        assert valid is False


class TestValidateDatabricksAuthFallbacks:

    @pytest.mark.asyncio
    async def test_db_exception_falls_through_to_no_auth_message(self):
        """When DB check raises, fallthrough to 'No Databricks auth' error."""
        f = make_factory(config={"group_id": "g1"})

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # its contract: no credential is None, never a raise
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
        ):
            # Make the DB session itself raise
            mock_sess_ctx.side_effect = Exception("DB session error")

            valid, msg = await f._validate_databricks_auth()

        assert valid is False
        assert (
            "No Databricks" in msg
            or "No authentication" in msg
            or "error" in msg.lower()
        )

    @pytest.mark.asyncio
    async def test_an_unregistered_auth_store_fails_closed(self):
        """The one error get_auth_context raises propagates: a process that never
        registered the auth store must not read as "no credential"."""
        f = make_factory()

        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            side_effect=AuthStoreNotRegistered("not registered"),
        ):
            with pytest.raises(AuthStoreNotRegistered):
                await f._validate_databricks_auth()

    @pytest.mark.asyncio
    async def test_no_auth_method_returns_false_with_message(self):
        """When no auth available at all, returns (False, helpful msg)."""
        f = make_factory(user_token=None)

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # its contract: no credential is None, never a raise
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess_ctx,
            patch(
                "src.services.databricks.workspace.service.DatabricksService"
            ) as mock_svc_cls,
        ):
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)
            # Service itself raises
            mock_svc_cls.side_effect = Exception("svc error")

            valid, msg = await f._validate_databricks_auth()

        assert valid is False


class TestDatabricksJobsToolAuthPaths:

    def _setup_jobs_tool(self, config=None, user_token=None):
        f = make_factory(config=config or {"group_id": "j-grp"}, user_token=user_token)
        info = tool_info("DatabricksJobsTool", 5, {})
        f._available_tools["DatabricksJobsTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["DatabricksJobsTool"] = cls
        return f, cls

    def test_user_token_from_context_when_factory_has_none(self):
        """User token extracted from context when factory has no user_token."""
        f, cls = self._setup_jobs_tool(user_token=None)

        with (
            patch("src.utils.user_context.UserContext") as mock_ctx,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # what it returns when no auth is configured
            ),
        ):
            mock_ctx.get_user_token.return_value = "ctx-token"
            f.create_tool("DatabricksJobsTool")

        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("user_token") == "ctx-token"

    def test_no_group_id_in_config_logs_warning(self):
        """DatabricksJobsTool logs warning when no group_id in config."""
        from src.services.tools.tool_factory import ToolFactory

        f = ToolFactory(config={"no_group": "true"})  # No group_id
        info = tool_info("DatabricksJobsTool", 5, {})
        f._available_tools["DatabricksJobsTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["DatabricksJobsTool"] = cls

        with (
            patch("src.utils.user_context.UserContext") as mock_ctx,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # what it returns when no auth is configured
            ),
        ):
            mock_ctx.get_user_token.return_value = None
            result = f.create_tool("DatabricksJobsTool")

        # Should succeed even without group_id (just logs warning)
        assert result is not None
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("group_id") is None

    def test_jobs_tool_api_keys_service_in_sync(self):
        """DatabricksJobsTool uses api_keys_service in sync context."""
        mock_svc = MagicMock()
        f = make_factory(
            config={"group_id": "g"}, api_keys_service=mock_svc, user_token=None
        )
        info = tool_info("DatabricksJobsTool", 5, {})
        f._available_tools["DatabricksJobsTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["DatabricksJobsTool"] = cls

        with (
            patch("src.utils.user_context.UserContext") as mock_ctx,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,  # what it returns when no auth is configured
            ),
            patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")),
            patch.object(
                f, "_get_api_key_async", new_callable=AsyncMock, return_value="jobs-key"
            ),
        ):
            mock_ctx.get_user_token.return_value = None
            result = f.create_tool("DatabricksJobsTool")

        assert result is not None
