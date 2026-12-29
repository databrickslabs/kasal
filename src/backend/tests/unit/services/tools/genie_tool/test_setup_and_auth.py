"""GenieTool input, init, URL building, auth headers and the token-permission probe."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.tools.genie_tool import GenieInput, GenieTool

from .support import make_aiohttp_mock


class TestGenieInput:
    def test_string_passthrough(self):
        inp = GenieInput(question="What is the total revenue?")
        assert inp.question == "What is the total revenue?"

    def test_dict_with_description_key(self):
        inp = GenieInput(question={"description": "top 10 campaigns"})
        assert inp.question == "top 10 campaigns"

    def test_dict_with_text_key(self):
        inp = GenieInput(question={"text": "average spend"})
        assert inp.question == "average spend"

    def test_dict_with_query_key(self):
        inp = GenieInput(question={"query": "total orders"})
        assert inp.question == "total orders"

    def test_dict_with_question_key(self):
        inp = GenieInput(question={"question": "revenue by month"})
        assert inp.question == "revenue by month"

    def test_dict_fallback_to_str(self):
        inp = GenieInput(question={"unknown_key": "data"})
        assert "unknown_key" in inp.question

    def test_non_dict_non_string(self):
        inp = GenieInput(question=42)
        assert inp.question == "42"


class TestGenieToolInit:
    def test_defaults_when_no_config(self):
        tool = GenieTool()
        assert tool._space_id is None
        assert tool._base_polling_delay == 5
        assert tool._max_calls == 5

    def test_space_id_from_spaceId(self):
        tool = GenieTool(tool_config={"spaceId": "abc123"})
        assert tool._space_id == "abc123"

    def test_space_id_from_spaceId_list(self):
        tool = GenieTool(tool_config={"spaceId": ["sp1", "sp2"]})
        assert tool._space_id == "sp1"

    def test_space_id_from_space_key(self):
        tool = GenieTool(tool_config={"space": "space-abc"})
        assert tool._space_id == "space-abc"

    def test_space_id_from_space_id_key(self):
        tool = GenieTool(tool_config={"space_id": "sid-123"})
        assert tool._space_id == "sid-123"

    def test_polling_config_from_tool_config(self):
        tool = GenieTool(
            tool_config={
                "polling_delay": 2,
                "max_polling_delay": 15,
                "timeout_minutes": 5,
                "exponential_backoff": False,
                "backoff_after_seconds": 60,
                "max_calls": 3,
                "max_result_rows": 50,
            }
        )
        assert tool._base_polling_delay == 2
        assert tool._max_polling_delay == 15
        assert tool._polling_timeout_minutes == 5
        assert tool._enable_exponential_backoff is False
        assert tool._max_calls == 3
        assert tool._max_result_rows == 50

    def test_tool_id_override(self):
        tool = GenieTool(tool_id=99)
        assert tool._tool_id == 99

    def test_user_token_stored(self):
        tool = GenieTool(user_token="tok123")
        assert tool._user_token == "tok123"

    def test_group_id_stored(self):
        tool = GenieTool(group_id="g-abc")
        assert tool._group_id == "g-abc"

    def test_set_user_token(self):
        tool = GenieTool()
        tool.set_user_token("newtok")
        assert tool._user_token == "newtok"


class TestMakeUrl:
    def test_basic_url_construction(self):
        tool = GenieTool()
        url = tool._make_url("https://example.com/", "/api/2.0/genie")
        assert url == "https://example.com/api/2.0/genie"

    def test_path_without_leading_slash(self):
        tool = GenieTool()
        url = tool._make_url("https://example.com", "api/2.0/genie")
        assert url == "https://example.com/api/2.0/genie"

    def test_space_id_placeholder_replaced(self):
        tool = GenieTool(tool_config={"spaceId": "space-99"})
        url = tool._make_url("https://x.com", "/api/{self._space_id}/conversations")
        assert "space-99" in url

    def test_space_id_placeholder_missing_raises(self):
        tool = GenieTool()  # no space_id
        with pytest.raises(ValueError, match="not configured"):
            tool._make_url("https://x.com", "/api/{self._space_id}/conv")


class TestGetWorkspaceUrl:
    @pytest.mark.asyncio
    async def test_returns_workspace_url(self):
        tool = GenieTool()
        mock_auth = AsyncMock()
        mock_auth.get_workspace_url = AsyncMock(return_value="https://ws.example.com")

        with patch("src.utils.databricks_auth._databricks_auth", mock_auth):
            url = await tool._get_workspace_url()
        assert url == "https://ws.example.com"

    @pytest.mark.asyncio
    async def test_raises_when_no_url(self):
        tool = GenieTool()
        mock_auth = AsyncMock()
        mock_auth.get_workspace_url = AsyncMock(return_value=None)

        with patch("src.utils.databricks_auth._databricks_auth", mock_auth):
            with pytest.raises(ValueError, match="workspace URL"):
                await tool._get_workspace_url()

    @pytest.mark.asyncio
    async def test_raises_on_exception(self):
        tool = GenieTool()
        mock_auth = AsyncMock()
        mock_auth.get_workspace_url = AsyncMock(
            side_effect=RuntimeError("network down")
        )

        with patch("src.utils.databricks_auth._databricks_auth", mock_auth):
            with pytest.raises(ValueError):
                await tool._get_workspace_url()


class TestGetAuthHeaders:
    @pytest.mark.asyncio
    async def test_returns_headers_when_auth_ok(self):
        tool = GenieTool(tool_config={"spaceId": "s1"}, user_token="tok", group_id="g1")
        mock_auth_ctx = MagicMock()
        mock_auth_ctx.get_headers.return_value = {"Authorization": "Bearer tok"}

        with patch(
            "src.utils.databricks_auth.get_auth_context",
            AsyncMock(return_value=mock_auth_ctx),
        ):
            with patch("src.utils.user_context.UserContext"):
                headers = await tool._get_auth_headers()
        assert headers["Authorization"] == "Bearer tok"
        assert "User-Agent" in headers

    @pytest.mark.asyncio
    async def test_returns_none_when_no_auth(self):
        tool = GenieTool()
        with patch(
            "src.utils.databricks_auth.get_auth_context", AsyncMock(return_value=None)
        ):
            with patch("src.utils.user_context.UserContext"):
                headers = await tool._get_auth_headers()
        assert headers is None

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        tool = GenieTool()
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            AsyncMock(side_effect=Exception("boom")),
        ):
            headers = await tool._get_auth_headers()
        assert headers is None


class TestTestTokenPermissions:
    @pytest.mark.asyncio
    async def test_returns_true_on_200(self):
        tool = GenieTool()
        headers = {"Authorization": "Bearer tok"}

        mock_session = make_aiohttp_mock(200)

        with patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            return_value=mock_session,
        ):
            result = await tool._test_token_permissions(
                headers, "https://ws.example.com"
            )

        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_on_403(self):
        tool = GenieTool()
        headers = {"Authorization": "Bearer tok"}

        mock_session = make_aiohttp_mock(403, text="Forbidden")

        with patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            return_value=mock_session,
        ):
            result = await tool._test_token_permissions(
                headers, "https://ws.example.com"
            )

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_on_unexpected_status(self):
        tool = GenieTool()
        headers = {"Authorization": "Bearer tok"}

        mock_session = make_aiohttp_mock(500, text="Internal Error")

        with patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            return_value=mock_session,
        ):
            result = await tool._test_token_permissions(
                headers, "https://ws.example.com"
            )

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_on_exception(self):
        tool = GenieTool()
        headers = {"Authorization": "Bearer tok"}

        with patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            side_effect=Exception("network error"),
        ):
            result = await tool._test_token_permissions(
                headers, "https://ws.example.com"
            )

        assert result is False

    @pytest.mark.asyncio
    async def test_jwt_token_decoded_for_scopes(self):
        """JWT token with missing scopes logs warning but 200 response returns True."""
        tool = GenieTool()
        import base64

        payload = (
            base64.urlsafe_b64encode(
                json.dumps({"sub": "test", "scope": "other-scope"}).encode()
            )
            .decode()
            .rstrip("=")
        )
        fake_jwt = f"eyJhbGciOiJSUzI1NiJ9.{payload}.sig"
        headers = {"Authorization": f"Bearer {fake_jwt}"}

        mock_session = make_aiohttp_mock(200)

        with patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            return_value=mock_session,
        ):
            result = await tool._test_token_permissions(
                headers, "https://ws.example.com"
            )

        assert result is True  # 200 response means success regardless of scope warning
