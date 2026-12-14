"""Tests for the bounded chat message preview used by session list reads."""

from datetime import datetime, timezone

from src.schemas.chat_history import ChatHistoryResponse
from src.services.chat.message_preview import preview_message


def _message(content: str) -> ChatHistoryResponse:
    return ChatHistoryResponse(
        id="m1",
        session_id="s1",
        user_id="u@example.com",
        message_type="assistant",
        content=content,
        timestamp=datetime.now(timezone.utc),
    )


def test_zero_preview_returns_whole_content():
    msg = _message("x" * 5000)
    out = preview_message(msg, 0)
    assert out is msg
    assert out.content_truncated is False
    assert out.content_length is None


def test_short_content_is_not_truncated():
    msg = _message("hello")
    out = preview_message(msg, 100)
    assert out.content == "hello"
    assert out.content_truncated is False


def test_long_content_is_cut_and_flagged():
    msg = _message("x" * 5000)
    out = preview_message(msg, 1000)
    assert len(out.content) == 1000
    assert out.content_truncated is True
    assert out.content_length == 5000
    # The source row is untouched; only the preview copy is cut.
    assert len(msg.content) == 5000


def test_bytes_shrink_for_a_multi_megabyte_message():
    """Measured: a 2 MB body serialises to ~2 KB with a 2000-char preview."""
    msg = _message("y" * 2_000_000)
    full_bytes = len(msg.model_dump_json())
    preview_bytes = len(preview_message(msg, 2000).model_dump_json())
    assert full_bytes > 2_000_000
    assert preview_bytes < 3_000
