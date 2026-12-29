"""Regression: the jobs request URL uses the host after the host check.

``_make_api_call`` used to build the URL from the configured host before
``assert_tool_host`` ran. When the check returns a different host, the request
must still go to the checked host.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool

CONFIGURED_HOST = "configured.example.com"
CHECKED_HOST = "checked.example.com"


class _StopAfterUrl(Exception):
    pass


def test_request_url_uses_the_host_returned_by_the_check():
    tool = DatabricksJobsTool(tool_config={"group_id": "g1"})
    tool._host = CONFIGURED_HOST
    tool._host_checked = False
    captured = {}

    session = MagicMock()

    def _request(**kwargs):
        captured["url"] = kwargs["url"]
        raise _StopAfterUrl()

    session.request.side_effect = _request
    session_cm = MagicMock()
    session_cm.__aenter__ = AsyncMock(return_value=session)
    session_cm.__aexit__ = AsyncMock(return_value=False)

    with (
        patch(
            "src.services.tools.databricks_jobs_tool.assert_tool_host",
            AsyncMock(return_value=CHECKED_HOST),
        ),
        patch.object(tool, "_get_auth_headers", AsyncMock(return_value={})),
        patch(
            "src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession",
            return_value=session_cm,
        ),
    ):
        try:
            asyncio.run(tool._make_api_call("GET", "/api/2.2/jobs/list"))
        except Exception:  # the stub request aborts the call once the URL is seen
            pass

    assert captured["url"].startswith(f"https://{CHECKED_HOST}")
    assert CONFIGURED_HOST not in captured["url"]
