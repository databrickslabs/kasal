"""ChatHistoryService edge cases: empty or large content, several groups, default paging, bad types."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from src.services.chat.history import ChatHistoryService
from src.utils.user_context import GroupContext

from .support import build_service, make_chat_history_row, make_group_context


class TestEdgeCases:
    """Additional edge-case and boundary tests."""

    @pytest.mark.asyncio
    async def test_save_message_accepts_empty_content(self):
        """Empty content is accepted. assistant/result/trace/execution messages
        carry their payload in generation_result with no text; the base schema's
        old min_length=1 rejected them, so the message was dropped and the 422
        was mis-logged as 'Error in Lakebase session'. Content stays required
        (must be present) but may now be an empty string.
        """
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="result",
            content="",
            generation_result={"crew": {"name": "x"}},
        )
        assert result is not None

    @pytest.mark.asyncio
    async def test_save_message_with_large_generation_result(self):
        """A large dict is passed through without modification."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        big = {f"key_{i}": f"value_{i}" for i in range(500)}

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="assistant",
            content="big",
            generation_result=big,
        )

        assert result.generation_result == big

    @pytest.mark.asyncio
    async def test_get_chat_session_with_multiple_group_ids(self):
        """Multiple group_ids are forwarded to the repository."""
        svc, repo = build_service(ChatHistoryService)
        repo.get_by_session_and_group = AsyncMock(return_value=[])
        ctx = make_group_context(group_ids=["g1", "g2", "g3"])

        await svc.get_chat_session("s1", group_context=ctx)

        call_kwargs = repo.get_by_session_and_group.call_args[1]
        assert call_kwargs["group_ids"] == ["g1", "g2", "g3"]

    @pytest.mark.asyncio
    async def test_delete_session_with_multiple_group_ids(self):
        """Multiple group_ids are forwarded to delete_session."""
        svc, repo = build_service(ChatHistoryService)
        repo.delete_session = AsyncMock(return_value=True)
        ctx = make_group_context(group_ids=["g1", "g2"])

        result = await svc.delete_session("s1", group_context=ctx)

        assert result is True
        repo.delete_session.assert_awaited_once_with(
            session_id="s1",
            group_ids=["g1", "g2"],
        )

    @pytest.mark.asyncio
    async def test_get_chat_session_default_pagination(self):
        """Defaults: page=0, per_page=50."""
        svc, repo = build_service(ChatHistoryService)
        repo.get_by_session_and_group = AsyncMock(return_value=[])
        ctx = make_group_context()

        await svc.get_chat_session("s1", group_context=ctx)

        repo.get_by_session_and_group.assert_awaited_once_with(
            session_id="s1",
            group_ids=ctx.group_ids,
            page=0,
            per_page=50,
        )

    @pytest.mark.asyncio
    async def test_get_chat_session_stubs_large_results_only_when_asked(self):
        """result_preview_chars stubs a big surface in the list; 0 keeps it."""
        svc, repo = build_service(ChatHistoryService)
        surface = {"components": ["x" * 5000]}
        row = make_chat_history_row(
            message_type="assistant",
            generation_result={
                "__chatmode": {"resultType": "a2ui", "resultData": surface}
            },
        )
        repo.get_by_session_and_group = AsyncMock(return_value=[row])
        ctx = make_group_context()

        [whole] = await svc.get_chat_session("s1", group_context=ctx)
        [stub] = await svc.get_chat_session(
            "s1", group_context=ctx, result_preview_chars=1000
        )

        assert whole.generation_result_truncated is False
        assert whole.generation_result["__chatmode"]["resultData"] == surface
        assert stub.generation_result_truncated is True
        assert stub.generation_result == {"__chatmode": {"resultType": "a2ui"}}
        # The ORM row is not modified by the preview.
        assert row.generation_result["__chatmode"]["resultData"] == surface

    @pytest.mark.asyncio
    async def test_get_group_sessions_default_pagination(self):
        """Defaults: page=0, per_page=20."""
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
    async def test_save_message_group_context_with_no_primary_group(self):
        """If group_context has empty group_ids, primary_group_id is None."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        ctx = GroupContext(group_ids=[], group_email="u@example.com")

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="user",
            content="c",
            group_context=ctx,
        )

        # primary_group_id returns None for empty list
        assert result.group_id is None
        assert result.group_email == "u@example.com"

    @pytest.mark.asyncio
    async def test_save_message_returns_consistent_id_and_timestamp(self):
        """The same id and timestamp in the returned DTO match what was persisted."""
        svc, repo = build_service(ChatHistoryService)
        persisted_data = None

        async def capture_create(data):
            nonlocal persisted_data
            persisted_data = dict(data)
            return MagicMock()

        repo.create = AsyncMock(side_effect=capture_create)

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="user",
            content="c",
        )

        assert persisted_data is not None
        assert result.id == persisted_data["id"]
        assert result.timestamp == persisted_data["timestamp"]

    @pytest.mark.asyncio
    async def test_get_user_sessions_empty_result(self):
        """Repository returning empty list results in empty response list."""
        svc, repo = build_service(ChatHistoryService)
        repo.get_user_sessions = AsyncMock(return_value=[])
        ctx = make_group_context()

        result = await svc.get_user_sessions("u1", group_context=ctx)

        assert result == []

    @pytest.mark.asyncio
    async def test_count_session_messages_returns_zero_from_repo(self):
        """Repository returning 0 is correctly forwarded."""
        svc, repo = build_service(ChatHistoryService)
        repo.count_messages_by_session = AsyncMock(return_value=0)
        ctx = make_group_context()

        result = await svc.count_session_messages("s1", group_context=ctx)

        assert result == 0

    @pytest.mark.asyncio
    async def test_save_message_invalid_message_type_raises_validation_error(self):
        """An invalid message_type raises ValidationError from the response schema."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        with pytest.raises(ValidationError):
            await svc.save_message(
                session_id="s",
                user_id="u",
                message_type="invalid_type",
                content="hello",
            )

    @pytest.mark.asyncio
    async def test_save_message_without_no_group_context_data_dict_has_no_group_keys(
        self,
    ):
        """When group_context is None, the dict passed to repository.create
        should NOT contain group_id or group_email keys."""
        svc, repo = build_service(ChatHistoryService)
        captured = {}

        async def capture(data):
            captured.update(data)
            return MagicMock()

        repo.create = AsyncMock(side_effect=capture)

        await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="user",
            content="text",
            group_context=None,
        )

        assert "group_id" not in captured
        assert "group_email" not in captured

    @pytest.mark.asyncio
    async def test_save_message_with_group_context_data_dict_has_group_keys(self):
        """When group_context is provided, the dict passed to repository.create
        should contain group_id and group_email keys."""
        svc, repo = build_service(ChatHistoryService)
        captured = {}

        async def capture(data):
            captured.update(data)
            return MagicMock()

        repo.create = AsyncMock(side_effect=capture)
        ctx = make_group_context(group_ids=["gx"], group_email="a@b.com")

        await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="user",
            content="text",
            group_context=ctx,
        )

        assert captured["group_id"] == "gx"
        assert captured["group_email"] == "a@b.com"
