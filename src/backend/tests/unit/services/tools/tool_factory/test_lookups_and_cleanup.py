"""ToolFactory tool-info and API-key lookups, the private-loop runner, cleanup and auth validation."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_factory, make_tool_info


class TestGetToolInfo:

    def test_returns_tool_by_title(self):
        f = make_factory()
        info = make_tool_info("SomeTool", 7)
        f._available_tools["SomeTool"] = info

        result = f.get_tool_info("SomeTool")
        assert result is info

    def test_returns_tool_by_string_id(self):
        f = make_factory()
        info = make_tool_info("Tool2", 99)
        f._available_tools["99"] = info

        result = f.get_tool_info("99")
        assert result is info

    def test_returns_tool_by_int_id(self):
        f = make_factory()
        info = make_tool_info("Tool3", 5)
        f._available_tools["5"] = info

        result = f.get_tool_info(5)
        assert result is info

    def test_returns_none_when_not_found(self):
        f = make_factory()
        result = f.get_tool_info("does-not-exist")
        assert result is None

    def test_returns_none_for_empty_tools(self):
        f = make_factory()
        f._available_tools = {}
        result = f.get_tool_info("anything")
        assert result is None


class TestGetApiKeyAsync:

    @pytest.mark.asyncio
    async def test_returns_none_without_service(self):
        f = make_factory()
        result = await f._get_api_key_async("TEST_KEY")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_key_from_service(self):
        mock_svc = AsyncMock()
        key_obj = MagicMock()
        key_obj.encrypted_value = "encrypted-abc"
        mock_svc.find_by_name = AsyncMock(return_value=key_obj)

        f = make_factory(api_keys_service=mock_svc)
        # create() records the loop the service's session belongs to.
        f._service_loop = asyncio.get_running_loop()

        with patch(
            "src.services.tools.tool_factory.EncryptionUtils.decrypt_value",
            return_value="plain-key",
        ):
            result = await f._get_api_key_async("MY_KEY")

        assert result == "plain-key"

    @pytest.mark.asyncio
    async def test_returns_none_when_service_raises(self):
        mock_svc = AsyncMock()
        mock_svc.find_by_name = AsyncMock(side_effect=Exception("DB error"))

        f = make_factory(api_keys_service=mock_svc)

        with patch(
            "src.db.loop_operations.execute_db_operation_with_fresh_engine",
            new_callable=AsyncMock,
            side_effect=Exception("DB down"),
        ):
            result = await f._get_api_key_async("MISSING_KEY")

        assert result is None

    @pytest.mark.asyncio
    async def test_falls_back_to_fresh_engine_when_no_service(self):
        f = make_factory()

        with patch(
            "src.db.loop_operations.execute_db_operation_with_fresh_engine",
            new_callable=AsyncMock,
            return_value="fallback-key",
        ):
            result = await f._get_api_key_async("FALLBACK_KEY")

        assert result == "fallback-key"


class TestRunInNewLoop:

    def test_executes_coroutine_and_returns_result(self):
        f = make_factory()

        async def sample_coroutine():
            return 42

        result = f._run_in_new_loop(sample_coroutine)
        assert result == 42

    def test_propagates_exception_from_coroutine(self):
        f = make_factory()

        async def failing_coroutine():
            raise ValueError("boom")

        with pytest.raises(ValueError, match="boom"):
            f._run_in_new_loop(failing_coroutine)


class TestCleanup:

    def test_cleanup_does_not_raise(self):
        f = make_factory()
        f.cleanup()  # Should complete without error

    def test_del_calls_cleanup(self):
        f = make_factory()
        with patch.object(f, "cleanup") as mock_cleanup:
            f.__del__()
        mock_cleanup.assert_called_once()


class TestValidateDatabricksAuth:

    @pytest.mark.asyncio
    async def test_returns_true_when_user_token_present(self):
        f = make_factory(user_token="my-obo-token")
        valid, msg = await f._validate_databricks_auth()
        assert valid is True
        assert "OBO" in msg

    @pytest.mark.asyncio
    async def test_returns_true_when_unified_auth_available(self):
        f = make_factory()

        mock_auth = MagicMock()
        mock_auth.token = "tok"
        mock_auth.workspace_url = None

        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=mock_auth,
        ):
            valid, msg = await f._validate_databricks_auth()

        assert valid is True

    @pytest.mark.asyncio
    async def test_returns_false_when_no_auth_available(self):
        f = make_factory()

        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=None,  # its contract: no credential is None, never a raise
        ):
            mock_sess_ctx = MagicMock()
            mock_sess = AsyncMock()
            mock_sess_ctx.return_value.__aenter__ = AsyncMock(return_value=mock_sess)
            mock_sess_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

            mock_svc_cls = MagicMock()
            mock_svc = AsyncMock()
            mock_svc.get_databricks_config = AsyncMock(return_value=None)
            mock_svc_cls.return_value = mock_svc

            with (
                patch("src.db.session.routed_scoped_session", mock_sess_ctx),
                patch(
                    "src.services.databricks.workspace.service.DatabricksService",
                    mock_svc_cls,
                ),
            ):
                valid, msg = await f._validate_databricks_auth()

        assert valid is False
