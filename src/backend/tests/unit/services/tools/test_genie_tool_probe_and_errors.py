"""GenieTool: the permission probe runs once per tool, and a missing space is named.

Live: every question listed all spaces first (a probe), logged ERROR "MISSING SCOPES"
for a valid CLI token, and a space that does not exist answered "verify your API token".
"""

import base64
import json
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from src.services.tools.genie_tool import GenieTool


def _session(json_data):
    response = MagicMock()
    response.status = 200
    response.json = AsyncMock(return_value=json_data)
    response.raise_for_status = MagicMock()
    response.__aenter__ = AsyncMock(return_value=response)
    response.__aexit__ = AsyncMock(return_value=False)
    session = MagicMock()
    session.get = MagicMock(return_value=response)
    session.post = MagicMock(return_value=response)
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    return session


@pytest.mark.asyncio
async def test_the_permission_probe_runs_once_per_tool_not_per_question():
    tool = GenieTool(tool_config={"spaceId": "s1"})
    probe = AsyncMock(return_value=True)
    with (
        patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ),
        patch.object(
            tool,
            "_get_auth_headers",
            AsyncMock(return_value={"Authorization": "Bearer t"}),
        ),
        patch.object(tool, "_test_token_permissions", probe),
        patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            return_value=_session({"conversation_id": "c", "message_id": "m"}),
        ),
    ):
        await tool._start_or_continue_conversation("first")
        await tool._start_or_continue_conversation("second")

    assert probe.await_count == 1


@pytest.mark.asyncio
async def test_an_all_apis_token_is_not_reported_as_missing_scopes(caplog):
    claims = json.dumps({"scope": "all-apis offline_access"}).encode()
    payload = base64.urlsafe_b64encode(claims).decode().rstrip("=")
    headers = {"Authorization": f"Bearer eyJhbGciOiJSUzI1NiJ9.{payload}.sig"}
    tool = GenieTool(tool_config={"spaceId": "s1"})
    response = MagicMock()
    response.status = 200
    response.__aenter__ = AsyncMock(return_value=response)
    response.__aexit__ = AsyncMock(return_value=False)
    session = MagicMock()
    session.get = MagicMock(return_value=response)
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)

    with (
        caplog.at_level(logging.INFO, logger="src.services.tools.genie_tool"),
        patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession", return_value=session
        ),
    ):
        assert await tool._test_token_permissions(headers, "https://ws.example.com")

    scope_warnings = [
        r
        for r in caplog.records
        if r.levelno >= logging.WARNING and "scope" in r.getMessage().lower()
    ]
    assert scope_warnings == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_a_missing_or_hidden_space_is_named_not_blamed_on_the_token(status):
    tool = GenieTool(tool_config={"spaceId": "01abc"})
    error = aiohttp.ClientResponseError(MagicMock(), (), status=status, message="no")
    with patch.object(
        tool, "_start_or_continue_conversation", AsyncMock(side_effect=error)
    ):
        answer = await tool._run_async("How many orders?")

    assert "01abc was not found, or this identity has no access" in answer
    assert "API token" not in answer
