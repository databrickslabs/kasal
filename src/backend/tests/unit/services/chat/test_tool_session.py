"""chat_tool_session: a failing closing commit must not fail an answered turn."""

import logging
from contextlib import asynccontextmanager
from unittest.mock import patch

import pytest

from src.services.chat.tool_session import chat_tool_session


class _Scope:
    """Records how routed_scoped_session() was exited."""

    def __init__(self, commit_error: Exception | None = None) -> None:
        self.commit_error = commit_error
        self.session = object()
        self.exit_exc: list = []

    def factory(self):
        scope = self

        @asynccontextmanager
        async def _routed():
            try:
                yield scope.session
            except BaseException as exc:
                scope.exit_exc.append(exc)
                raise
            scope.exit_exc.append(None)
            if scope.commit_error is not None:
                raise scope.commit_error

        return _routed()


@pytest.mark.asyncio
async def test_closing_commit_failure_is_logged_not_raised(caplog):
    scope = _Scope(commit_error=RuntimeError("another operation is in progress"))
    with patch("src.db.session.routed_scoped_session", scope.factory):
        with caplog.at_level(logging.WARNING, logger="src.services.chat.tool_session"):
            async with chat_tool_session("exec-1") as session:
                assert session is scope.session

    assert scope.exit_exc == [None]
    assert any("exec-1" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_error_inside_the_block_still_fails_the_turn():
    scope = _Scope()
    boom = ValueError("kickoff failed")
    with patch("src.db.session.routed_scoped_session", scope.factory):
        with pytest.raises(ValueError, match="kickoff failed"):
            async with chat_tool_session("exec-2"):
                raise boom

    # The routed scope saw the exception (so it rolls back), not a clean exit.
    assert scope.exit_exc == [boom]


@pytest.mark.asyncio
async def test_clean_exit_commits_once():
    scope = _Scope()
    with patch("src.db.session.routed_scoped_session", scope.factory):
        async with chat_tool_session("exec-3"):
            pass
    assert scope.exit_exc == [None]
