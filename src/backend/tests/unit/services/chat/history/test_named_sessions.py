"""Named sessions: create, list, rename, touch on save, delete, and message updates."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.services.chat.history import ChatHistoryService

from .support import build_service, make_chat_history_row, make_group_context


class TestNamedSessions:
    """create/list/rename named sessions + message updates + id passthrough."""

    @pytest.mark.asyncio
    async def test_create_named_session_with_group(self):
        svc, _ = build_service(ChatHistoryService)
        svc.session_repository.create = AsyncMock(
            side_effect=lambda d: SimpleNamespace(**d)
        )
        ctx = make_group_context()

        record = await svc.create_named_session(
            user_id="u@example.com",
            title="My Chat",
            session_id="sess-42",
            group_context=ctx,
        )

        assert record.id == "sess-42"
        assert record.title == "My Chat"
        assert record.group_id == "grp-1"
        assert record.user_id == "u@example.com"

    @pytest.mark.asyncio
    async def test_create_named_session_generates_id_and_default_title(self):
        svc, _ = build_service(ChatHistoryService)
        svc.session_repository.create = AsyncMock(
            side_effect=lambda d: SimpleNamespace(**d)
        )

        record = await svc.create_named_session(user_id="u@example.com", title="")

        assert record.id  # generated
        assert record.title == "New Chat"

    @pytest.mark.asyncio
    async def test_list_named_sessions_scoped_to_group_and_user(self):
        svc, _ = build_service(ChatHistoryService)
        rows = [SimpleNamespace(id="s1"), SimpleNamespace(id="s2")]
        svc.session_repository.list_by_group_and_user = AsyncMock(return_value=rows)
        ctx = make_group_context(group_ids=["g1", "g2"])

        result = await svc.list_named_sessions(
            user_id="u@example.com", group_context=ctx
        )

        assert result == rows
        svc.session_repository.list_by_group_and_user.assert_awaited_once_with(
            group_ids=["g1", "g2"], user_id="u@example.com", page=0, per_page=50
        )

    @pytest.mark.asyncio
    async def test_list_named_sessions_no_group_returns_empty(self):
        svc, _ = build_service(ChatHistoryService)
        assert (
            await svc.list_named_sessions(user_id="u@example.com", group_context=None)
            == []
        )

    @pytest.mark.asyncio
    async def test_rename_named_session(self):
        svc, _ = build_service(ChatHistoryService)
        renamed = SimpleNamespace(id="s1", title="Renamed")
        svc.session_repository.update_title = AsyncMock(return_value=renamed)
        ctx = make_group_context()

        result = await svc.rename_named_session("s1", "Renamed", group_context=ctx)

        assert result is renamed
        svc.session_repository.update_title.assert_awaited_once_with(
            "s1", ctx.group_ids, "Renamed"
        )

    @pytest.mark.asyncio
    async def test_save_message_honors_client_id_and_touches_session(self):
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        ctx = make_group_context()

        result = await svc.save_message(
            session_id="sess-1",
            user_id="u@example.com",
            message_type="user",
            content="hi",
            group_context=ctx,
            message_id_override="client-msg-7",
        )

        assert result.id == "client-msg-7"
        svc.session_repository.touch.assert_awaited_once_with("sess-1")

    @pytest.mark.asyncio
    async def test_save_message_touch_failure_does_not_break_save(self):
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        svc.session_repository.touch = AsyncMock(
            side_effect=Exception("no session row")
        )
        ctx = make_group_context()

        result = await svc.save_message(
            session_id="sess-1",
            user_id="u",
            message_type="user",
            content="hi",
            group_context=ctx,
        )
        assert result.content == "hi"

    @pytest.mark.asyncio
    async def test_delete_session_also_drops_named_row(self):
        svc, repo = build_service(ChatHistoryService)
        repo.delete_session = AsyncMock(
            return_value=False
        )  # no messages (empty session)
        svc.session_repository.delete_by_id_and_group = AsyncMock(return_value=True)
        ctx = make_group_context()

        assert await svc.delete_session("s1", group_context=ctx) is True
        svc.session_repository.delete_by_id_and_group.assert_awaited_once_with(
            "s1", ctx.group_ids
        )

    @pytest.mark.asyncio
    async def test_update_message_updates_fields(self):
        svc, repo = build_service(ChatHistoryService)
        row = make_chat_history_row(content="old")
        repo.get_by_id_and_group = AsyncMock(return_value=row)
        svc.session = AsyncMock()
        ctx = make_group_context()

        result = await svc.update_message(
            "msg-1",
            group_context=ctx,
            content="new content",
            generation_result={"k": "v"},
        )

        assert result is not None
        assert row.content == "new content"
        assert row.generation_result == {"k": "v"}

    @pytest.mark.asyncio
    async def test_update_message_not_found_returns_none(self):
        svc, repo = build_service(ChatHistoryService)
        repo.get_by_id_and_group = AsyncMock(return_value=None)
        ctx = make_group_context()

        assert (
            await svc.update_message("missing", group_context=ctx, content="x") is None
        )
