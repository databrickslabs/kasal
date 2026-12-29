"""Deleting a session, counting its messages, generating session ids and construction."""

from unittest.mock import AsyncMock, patch

import pytest

from src.services.chat.history import ChatHistoryService
from src.utils.user_context import GroupContext

from .support import build_service, make_group_context


class TestDeleteSession:
    """Tests for ChatHistoryService.delete_session."""

    @pytest.mark.asyncio
    async def test_returns_true_when_deleted(self):
        svc, repo = build_service(ChatHistoryService)
        repo.delete_session = AsyncMock(return_value=True)
        ctx = make_group_context()

        result = await svc.delete_session("sess-1", group_context=ctx)

        assert result is True
        repo.delete_session.assert_awaited_once_with(
            session_id="sess-1",
            group_ids=ctx.group_ids,
        )

    @pytest.mark.asyncio
    async def test_returns_false_when_not_found(self):
        svc, repo = build_service(ChatHistoryService)
        repo.delete_session = AsyncMock(return_value=False)
        ctx = make_group_context()

        result = await svc.delete_session("sess-999", group_context=ctx)

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_no_group_context(self):
        svc, repo = build_service(ChatHistoryService)

        result = await svc.delete_session("sess-1", group_context=None)

        assert result is False
        repo.delete_session.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_false_when_group_ids_empty(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=[], group_email="u@example.com")

        result = await svc.delete_session("sess-1", group_context=ctx)

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_group_ids_none(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=None, group_email="u@example.com")

        result = await svc.delete_session("sess-1", group_context=ctx)

        assert result is False

    @pytest.mark.asyncio
    async def test_propagates_repository_error(self):
        svc, repo = build_service(ChatHistoryService)
        repo.delete_session = AsyncMock(side_effect=RuntimeError("db"))
        ctx = make_group_context()

        with pytest.raises(RuntimeError, match="db"):
            await svc.delete_session("s1", group_context=ctx)


class TestCountSessionMessages:
    """Tests for ChatHistoryService.count_session_messages."""

    @pytest.mark.asyncio
    async def test_returns_count(self):
        svc, repo = build_service(ChatHistoryService)
        repo.count_messages_by_session = AsyncMock(return_value=42)
        ctx = make_group_context()

        result = await svc.count_session_messages("sess-1", group_context=ctx)

        assert result == 42
        repo.count_messages_by_session.assert_awaited_once_with(
            session_id="sess-1",
            group_ids=ctx.group_ids,
        )

    @pytest.mark.asyncio
    async def test_returns_zero_when_no_group_context(self):
        svc, repo = build_service(ChatHistoryService)

        result = await svc.count_session_messages("sess-1", group_context=None)

        assert result == 0
        repo.count_messages_by_session.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_zero_when_group_ids_empty(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=[], group_email="u@example.com")

        result = await svc.count_session_messages("sess-1", group_context=ctx)

        assert result == 0

    @pytest.mark.asyncio
    async def test_returns_zero_when_group_ids_none(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=None, group_email="u@example.com")

        result = await svc.count_session_messages("sess-1", group_context=ctx)

        assert result == 0

    @pytest.mark.asyncio
    async def test_propagates_repository_error(self):
        svc, repo = build_service(ChatHistoryService)
        repo.count_messages_by_session = AsyncMock(side_effect=RuntimeError("err"))
        ctx = make_group_context()

        with pytest.raises(RuntimeError, match="err"):
            await svc.count_session_messages("s1", group_context=ctx)

    @pytest.mark.asyncio
    async def test_returns_large_count(self):
        """Large counts are returned as-is from the repository."""
        svc, repo = build_service(ChatHistoryService)
        repo.count_messages_by_session = AsyncMock(return_value=999999)
        ctx = make_group_context()

        result = await svc.count_session_messages("sess-1", group_context=ctx)

        assert result == 999999


class TestGenerateSessionId:
    """Tests for ChatHistoryService.generate_session_id (sync method)."""

    def test_returns_uuid_string(self):
        svc, _ = build_service(ChatHistoryService)
        sid = svc.generate_session_id()
        assert isinstance(sid, str)
        assert len(sid) == 36  # standard UUID format

    def test_returns_unique_ids(self):
        svc, _ = build_service(ChatHistoryService)
        ids = {svc.generate_session_id() for _ in range(100)}
        assert len(ids) == 100

    def test_uuid_format(self):
        """Output matches 8-4-4-4-12 hex pattern."""
        import re

        svc, _ = build_service(ChatHistoryService)
        sid = svc.generate_session_id()
        pattern = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
        assert re.match(pattern, sid)


class TestInit:
    """Tests for ChatHistoryService initialization."""

    def test_repository_is_created(self):
        """ChatHistoryRepository is instantiated with the session."""
        session = AsyncMock()
        with patch("src.services.chat.history.ChatHistoryRepository") as RepoClass:
            repo_instance = AsyncMock()
            RepoClass.return_value = repo_instance
            svc = ChatHistoryService(session)

            RepoClass.assert_called_once_with(session)
            assert svc.repository is repo_instance

    def test_session_stored(self):
        """The session is stored via BaseService.__init__."""
        session = AsyncMock()
        with patch("src.services.chat.history.ChatHistoryRepository"):
            svc = ChatHistoryService(session)
            assert svc.session is session
