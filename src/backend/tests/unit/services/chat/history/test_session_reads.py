"""Reading one chat session and listing a user's or a group's sessions."""

from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from src.schemas.chat_history import ChatHistoryResponse
from src.services.chat.history import ChatHistoryService
from src.utils.user_context import GroupContext

from .support import build_service, make_chat_history_row, make_group_context


class TestGetChatSession:
    """Tests for ChatHistoryService.get_chat_session."""

    @pytest.mark.asyncio
    async def test_returns_list_of_responses(self):
        """Happy path: repository rows are converted to ChatHistoryResponse."""
        svc, repo = build_service(ChatHistoryService)
        rows = [
            make_chat_history_row(id="m1", content="a"),
            make_chat_history_row(id="m2", content="b"),
        ]
        repo.get_by_session_and_group = AsyncMock(return_value=rows)
        ctx = make_group_context()

        result = await svc.get_chat_session("sess-1", group_context=ctx)

        assert len(result) == 2
        assert all(isinstance(r, ChatHistoryResponse) for r in result)
        assert result[0].id == "m1"
        assert result[1].id == "m2"

    @pytest.mark.asyncio
    async def test_passes_pagination_to_repository(self):
        """page and per_page are forwarded."""
        svc, repo = build_service(ChatHistoryService)
        repo.get_by_session_and_group = AsyncMock(return_value=[])
        ctx = make_group_context()

        await svc.get_chat_session("sess-1", page=3, per_page=10, group_context=ctx)

        repo.get_by_session_and_group.assert_awaited_once_with(
            session_id="sess-1",
            group_ids=ctx.group_ids,
            page=3,
            per_page=10,
        )

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_group_context(self):
        """Without group_context the service short-circuits to []."""
        svc, repo = build_service(ChatHistoryService)

        result = await svc.get_chat_session("sess-1", group_context=None)

        assert result == []
        repo.get_by_session_and_group.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_empty(self):
        """group_context with empty group_ids triggers early return."""
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=[], group_email="u@example.com")

        result = await svc.get_chat_session("sess-1", group_context=ctx)

        assert result == []
        repo.get_by_session_and_group.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_none(self):
        """group_context with group_ids=None triggers early return."""
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=None, group_email="u@example.com")

        result = await svc.get_chat_session("sess-1", group_context=ctx)

        assert result == []

    @pytest.mark.asyncio
    async def test_propagates_repository_error(self):
        """Repository errors propagate."""
        svc, repo = build_service(ChatHistoryService)
        repo.get_by_session_and_group = AsyncMock(side_effect=RuntimeError("boom"))
        ctx = make_group_context()

        with pytest.raises(RuntimeError, match="boom"):
            await svc.get_chat_session("s", group_context=ctx)

    @pytest.mark.asyncio
    async def test_model_validate_called_on_each_row(self):
        """Each ORM row goes through ChatHistoryResponse.model_validate."""
        svc, repo = build_service(ChatHistoryService)
        row = make_chat_history_row(
            id="x1",
            session_id="s1",
            user_id="u1",
            message_type="assistant",
            content="response",
            intent="greet",
            confidence="0.9",
            group_id="g1",
            group_email="e@e.com",
        )
        repo.get_by_session_and_group = AsyncMock(return_value=[row])
        ctx = make_group_context()

        result = await svc.get_chat_session("s1", group_context=ctx)

        assert result[0].id == "x1"
        assert result[0].intent == "greet"
        assert result[0].confidence == "0.9"
        assert result[0].group_id == "g1"


class TestGetUserSessions:
    """Tests for ChatHistoryService.get_user_sessions."""

    @pytest.mark.asyncio
    async def test_returns_list_of_responses(self):
        svc, repo = build_service(ChatHistoryService)
        rows = [make_chat_history_row(id="m1")]
        repo.get_user_sessions = AsyncMock(return_value=rows)
        ctx = make_group_context()

        result = await svc.get_user_sessions("user-1", group_context=ctx)

        assert len(result) == 1
        assert isinstance(result[0], ChatHistoryResponse)

    @pytest.mark.asyncio
    async def test_passes_pagination(self):
        svc, repo = build_service(ChatHistoryService)
        repo.get_user_sessions = AsyncMock(return_value=[])
        ctx = make_group_context()

        await svc.get_user_sessions("u1", page=2, per_page=15, group_context=ctx)

        repo.get_user_sessions.assert_awaited_once_with(
            user_id="u1",
            group_ids=ctx.group_ids,
            page=2,
            per_page=15,
        )

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_group_context(self):
        svc, repo = build_service(ChatHistoryService)

        result = await svc.get_user_sessions("u1", group_context=None)

        assert result == []
        repo.get_user_sessions.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_empty(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=[], group_email="u@example.com")

        result = await svc.get_user_sessions("u1", group_context=ctx)

        assert result == []

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_none(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=None, group_email="u@example.com")

        result = await svc.get_user_sessions("u1", group_context=ctx)

        assert result == []

    @pytest.mark.asyncio
    async def test_default_pagination_values(self):
        """Defaults: page=0, per_page=20."""
        svc, repo = build_service(ChatHistoryService)
        repo.get_user_sessions = AsyncMock(return_value=[])
        ctx = make_group_context()

        await svc.get_user_sessions("u1", group_context=ctx)

        repo.get_user_sessions.assert_awaited_once_with(
            user_id="u1",
            group_ids=ctx.group_ids,
            page=0,
            per_page=20,
        )

    @pytest.mark.asyncio
    async def test_propagates_repository_error(self):
        svc, repo = build_service(ChatHistoryService)
        repo.get_user_sessions = AsyncMock(side_effect=ValueError("bad"))
        ctx = make_group_context()

        with pytest.raises(ValueError, match="bad"):
            await svc.get_user_sessions("u1", group_context=ctx)

    @pytest.mark.asyncio
    async def test_multiple_sessions_returned(self):
        """Multiple session rows are each converted to response DTOs."""
        svc, repo = build_service(ChatHistoryService)
        rows = [
            make_chat_history_row(id="m1", session_id="s1"),
            make_chat_history_row(id="m2", session_id="s2"),
            make_chat_history_row(id="m3", session_id="s3"),
        ]
        repo.get_user_sessions = AsyncMock(return_value=rows)
        ctx = make_group_context()

        result = await svc.get_user_sessions("u1", group_context=ctx)

        assert len(result) == 3
        assert [r.session_id for r in result] == ["s1", "s2", "s3"]


class TestGetGroupSessions:
    """Tests for ChatHistoryService.get_group_sessions."""

    @pytest.mark.asyncio
    async def test_returns_repository_result_directly(self):
        """Result from repository is returned as-is (list of dicts)."""
        svc, repo = build_service(ChatHistoryService)
        expected = [
            {
                "session_id": "s1",
                "user_id": "u1",
                "latest_timestamp": datetime.utcnow(),
                "message_count": 3,
            },
        ]
        repo.get_sessions_by_group = AsyncMock(return_value=expected)
        ctx = make_group_context()

        result = await svc.get_group_sessions(group_context=ctx)

        assert result == expected

    @pytest.mark.asyncio
    async def test_passes_pagination_and_user_id(self):
        svc, repo = build_service(ChatHistoryService)
        repo.get_sessions_by_group = AsyncMock(return_value=[])
        ctx = make_group_context()

        await svc.get_group_sessions(
            page=1, per_page=5, user_id="u1", group_context=ctx
        )

        repo.get_sessions_by_group.assert_awaited_once_with(
            group_ids=ctx.group_ids,
            user_id="u1",
            page=1,
            per_page=5,
        )

    @pytest.mark.asyncio
    async def test_user_id_defaults_to_none(self):
        svc, repo = build_service(ChatHistoryService)
        repo.get_sessions_by_group = AsyncMock(return_value=[])
        ctx = make_group_context()

        await svc.get_group_sessions(group_context=ctx)

        repo.get_sessions_by_group.assert_awaited_once_with(
            group_ids=ctx.group_ids,
            user_id=None,
            page=0,
            per_page=20,
        )

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_group_context(self):
        svc, repo = build_service(ChatHistoryService)

        result = await svc.get_group_sessions(group_context=None)

        assert result == []
        repo.get_sessions_by_group.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_empty(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=[], group_email="u@example.com")

        result = await svc.get_group_sessions(group_context=ctx)

        assert result == []

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_none(self):
        svc, repo = build_service(ChatHistoryService)
        ctx = GroupContext(group_ids=None, group_email="u@example.com")

        result = await svc.get_group_sessions(group_context=ctx)

        assert result == []

    @pytest.mark.asyncio
    async def test_propagates_repository_error(self):
        svc, repo = build_service(ChatHistoryService)
        repo.get_sessions_by_group = AsyncMock(side_effect=RuntimeError("fail"))
        ctx = make_group_context()

        with pytest.raises(RuntimeError, match="fail"):
            await svc.get_group_sessions(group_context=ctx)

    @pytest.mark.asyncio
    async def test_returns_multiple_sessions(self):
        """Multiple session dicts are returned without transformation."""
        svc, repo = build_service(ChatHistoryService)
        expected = [
            {
                "session_id": "s1",
                "user_id": "u1",
                "latest_timestamp": datetime.utcnow(),
                "message_count": 5,
            },
            {
                "session_id": "s2",
                "user_id": "u2",
                "latest_timestamp": datetime.utcnow(),
                "message_count": 2,
            },
        ]
        repo.get_sessions_by_group = AsyncMock(return_value=expected)
        ctx = make_group_context()

        result = await svc.get_group_sessions(group_context=ctx)

        assert len(result) == 2
        assert result[0]["session_id"] == "s1"
        assert result[1]["session_id"] == "s2"
