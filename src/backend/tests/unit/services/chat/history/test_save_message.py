"""ChatHistoryService.save_message: fields, group scoping, ids, timestamps and errors."""

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.schemas.chat_history import ChatHistoryResponse
from src.services.chat.history import ChatHistoryService

from .support import build_service, make_group_context


class TestSaveMessage:
    """Tests for ChatHistoryService.save_message."""

    @pytest.mark.asyncio
    async def test_save_message_basic(self):
        """Minimal call with required args returns a ChatHistoryResponse."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="sess-1",
            user_id="user-1",
            message_type="user",
            content="hi",
        )

        assert isinstance(result, ChatHistoryResponse)
        assert result.session_id == "sess-1"
        assert result.user_id == "user-1"
        assert result.message_type == "user"
        assert result.content == "hi"
        assert result.intent is None
        assert result.confidence is None
        assert result.generation_result is None
        assert result.group_id is None
        assert result.group_email is None
        repo.create.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_save_message_with_optional_fields(self):
        """All optional scalar fields are forwarded correctly."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        gen_result = {"agent": {"name": "Test"}}

        result = await svc.save_message(
            session_id="sess-2",
            user_id="user-2",
            message_type="assistant",
            content="response text",
            intent="generate_agent",
            confidence=0.95,
            generation_result=gen_result,
        )

        assert result.intent == "generate_agent"
        assert result.confidence == "0.95"
        assert result.generation_result == gen_result

    @pytest.mark.asyncio
    async def test_save_message_confidence_none_stays_none(self):
        """When confidence is None it should stay None (not be converted to string)."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="user",
            content="c",
            confidence=None,
        )

        assert result.confidence is None

    @pytest.mark.asyncio
    async def test_save_message_confidence_zero_converted(self):
        """confidence=0.0 is not None, so it should be stringified."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="user",
            content="c",
            confidence=0.0,
        )

        assert result.confidence == "0.0"

    @pytest.mark.asyncio
    async def test_save_message_with_group_context(self):
        """group_id and group_email are set when group_context is provided."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        ctx = make_group_context(group_ids=["grp-42"], group_email="a@b.com")

        result = await svc.save_message(
            session_id="sess-1",
            user_id="user-1",
            message_type="user",
            content="msg",
            group_context=ctx,
        )

        assert result.group_id == "grp-42"
        assert result.group_email == "a@b.com"

    @pytest.mark.asyncio
    async def test_save_message_without_group_context(self):
        """When group_context is None, group fields are absent from data."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="sess-1",
            user_id="user-1",
            message_type="user",
            content="msg",
            group_context=None,
        )

        assert result.group_id is None
        assert result.group_email is None

    @pytest.mark.asyncio
    async def test_save_message_id_and_timestamp_generated(self):
        """A UUID id and a UTC timestamp are generated before persisting."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="sess-1",
            user_id="user-1",
            message_type="user",
            content="hello",
        )

        # id should be a 36-char UUID string
        assert len(result.id) == 36
        assert isinstance(result.timestamp, datetime)

    @pytest.mark.asyncio
    async def test_save_message_repository_create_called_with_correct_data(self):
        """Verify the exact dict passed to repository.create."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())
        ctx = make_group_context(group_ids=["g1"], group_email="e@example.com")

        await svc.save_message(
            session_id="s1",
            user_id="u1",
            message_type="assistant",
            content="response",
            intent="greet",
            confidence=0.8,
            generation_result={"k": "v"},
            group_context=ctx,
        )

        call_args = repo.create.call_args
        data = call_args[0][0] if call_args[0] else call_args[1]
        assert data["session_id"] == "s1"
        assert data["user_id"] == "u1"
        assert data["message_type"] == "assistant"
        assert data["content"] == "response"
        assert data["intent"] == "greet"
        assert data["confidence"] == "0.8"
        assert data["generation_result"] == {"k": "v"}
        assert data["group_id"] == "g1"
        assert data["group_email"] == "e@example.com"
        # id and timestamp present
        assert "id" in data
        assert "timestamp" in data

    @pytest.mark.asyncio
    async def test_save_message_propagates_repository_error(self):
        """If repository.create raises, the error bubbles up."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(side_effect=RuntimeError("db error"))

        with pytest.raises(RuntimeError, match="db error"):
            await svc.save_message(
                session_id="s",
                user_id="u",
                message_type="user",
                content="c",
            )

    @pytest.mark.asyncio
    async def test_save_message_execution_message_type(self):
        """The 'execution' message type is accepted by the schema."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="execution",
            content="run started",
        )

        assert result.message_type == "execution"

    @pytest.mark.asyncio
    async def test_save_message_trace_message_type(self):
        """The 'trace' message type is accepted by the schema."""
        svc, repo = build_service(ChatHistoryService)
        repo.create = AsyncMock(return_value=MagicMock())

        result = await svc.save_message(
            session_id="s",
            user_id="u",
            message_type="trace",
            content="trace data",
        )

        assert result.message_type == "trace"
