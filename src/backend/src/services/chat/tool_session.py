"""The session a chat turn builds its tools and runs its kickoff on.

A chat turn holds one routed session from tool construction until after the
agent has answered (MCP and tool resources must stay live for the kickoff). Its
closing commit therefore runs after the answer exists. If that commit fails,
the turn's answer is already written and streamed, so the failure must not
turn the run FAILED: it is logged and the turn completes. An exception raised
inside the block is not touched; it still fails the turn as before.

On Lakebase this commit failed with asyncpg "cannot perform operation: another
operation is in progress" after a tool builder had queried this session from
a throwaway event loop (fixed in ``ToolFactory._get_api_key_async``); this
guard keeps any later failure of the same kind from discarding an answer.
"""

import logging
import sys
from contextlib import asynccontextmanager
from typing import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)


@asynccontextmanager
async def chat_tool_session(execution_id: str) -> AsyncIterator[AsyncSession]:
    """``routed_scoped_session()`` whose clean-exit failure is logged, not raised."""
    from src.db.session import routed_scoped_session

    scope = routed_scoped_session()
    session = await scope.__aenter__()
    try:
        yield session
    except BaseException:
        await scope.__aexit__(*sys.exc_info())
        raise
    try:
        await scope.__aexit__(None, None, None)
    except Exception:  # noqa: BLE001 — the answer exists; the run must not fail
        logger.warning(
            "[light_agent] closing the tool session of %s failed after the "
            "answer; the turn completes with its answer",
            execution_id,
            exc_info=True,
        )
