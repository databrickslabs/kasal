"""The request's timeout reaches the HTTP call to the AgentBricks endpoint.

The repository used to post with a fixed 120 seconds, so a request asking for
longer still failed at 120 while the service waited for the longer bound.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.repositories.agentbricks_repository import AgentBricksRepository
from src.schemas.agentbricks import (
    AgentBricksExecutionRequest,
    AgentBricksMessage,
    AgentBricksQueryRequest,
    AgentBricksQueryResponse,
    AgentBricksQueryStatus,
)


@pytest.mark.asyncio
async def test_execute_query_hands_the_request_timeout_on():
    repo = AgentBricksRepository()
    answered = AgentBricksQueryResponse(
        response="ok", status=AgentBricksQueryStatus.SUCCESS
    )
    with patch.object(repo, "query_endpoint", new_callable=AsyncMock) as query:
        query.return_value = answered
        await repo.execute_query(
            AgentBricksExecutionRequest(endpoint_name="ep", question="q", timeout=300)
        )
    assert query.await_args.args[0].timeout == 300


@pytest.mark.asyncio
@pytest.mark.parametrize("asked, sent", [(300, 300), (None, 120)])
async def test_the_http_call_waits_as_long_as_the_request_allows(asked, sent):
    repo = AgentBricksRepository()
    reply = MagicMock(status_code=200)
    reply.json.return_value = {"output": [{"content": [{"text": "ok"}]}]}
    with (
        patch.object(repo, "_get_auth_headers", new=AsyncMock(return_value=({}, None))),
        patch.object(
            repo, "_make_url", new=AsyncMock(return_value="https://example.com/x")
        ),
        patch.object(repo._client, "post", new=AsyncMock(return_value=reply)) as post,
    ):
        await repo.query_endpoint(
            AgentBricksQueryRequest(
                endpoint_name="ep",
                messages=[AgentBricksMessage(role="user", content="q")],
                timeout=asked,
            )
        )
    assert post.await_args.kwargs["timeout"] == sent
