"""Tests for the bounded chat message preview used by session list reads."""

from datetime import datetime, timezone

from src.schemas.chat_history import ChatHistoryResponse
from src.services.chat.message_preview import (
    preview_generation_result,
    preview_message,
)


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


# --- generation_result stubs (result_preview_chars) -------------------------

_SURFACE = {
    "surfaceKind": "document",
    "root": "root",
    "components": [
        {"id": f"c{i}", "component": "Text", "text": "z" * 100} for i in range(12000)
    ],
}


def _card(generation_result):
    return ChatHistoryResponse(
        id="m2",
        session_id="s1",
        user_id="u@example.com",
        message_type="assistant",
        content="",
        generation_result=generation_result,
        timestamp=datetime.now(timezone.utc),
    )


def _a2ui_card():
    return _card(
        {
            "__chatmode": {
                "resultType": "a2ui",
                "resultData": _SURFACE,
                "executionId": "job-1",
                "capability": "decks",
            }
        }
    )


def test_zero_result_preview_returns_the_message_unchanged():
    msg = _a2ui_card()
    assert preview_generation_result(msg, 0) is msg


def test_small_generation_result_is_kept_whole():
    msg = _card({"__chatmode": {"resultType": "a2ui", "resultData": {"root": "r"}}})
    out = preview_generation_result(msg, 200_000)
    assert out is msg
    assert out.generation_result_truncated is False


def test_large_surface_is_stubbed_keeping_the_envelope():
    msg = _a2ui_card()
    out = preview_generation_result(msg, 200_000)
    envelope = out.generation_result["__chatmode"]
    assert out.generation_result_truncated is True
    assert out.generation_result_length > 1_000_000
    assert "resultData" not in envelope
    # What the client needs to know what the message is, and to restore it.
    assert envelope == {
        "resultType": "a2ui",
        "executionId": "job-1",
        "capability": "decks",
    }
    # The source (and so the stored row) is untouched.
    assert msg.generation_result["__chatmode"]["resultData"] is _SURFACE


def test_large_uncapped_step_text_is_left_out():
    msg = _card({"__chatmode": {"fullContent": "w" * 300_000, "executionId": "job-2"}})
    out = preview_generation_result(msg, 200_000)
    assert out.generation_result == {"__chatmode": {"executionId": "job-2"}}


def test_a_large_top_level_value_outside_the_envelope_is_left_out():
    msg = _card({"plan": "p" * 300_000, "kind": "plan"})
    out = preview_generation_result(msg, 200_000)
    assert out.generation_result == {"kind": "plan"}


def test_a_trace_step_is_never_stubbed():
    msg = _card(
        {"__chatmode": {"resultType": "trace", "resultData": {"detail": "d" * 300_000}}}
    )
    assert preview_generation_result(msg, 200_000) is msg


def test_bytes_shrink_for_a_surface_card():
    """Measured: a ~1.4 MB surface card serialises to a few hundred bytes."""
    msg = _a2ui_card()
    full_bytes = len(msg.model_dump_json())
    stub_bytes = len(preview_generation_result(msg, 200_000).model_dump_json())
    assert full_bytes > 1_000_000
    assert stub_bytes < 1_000


# --- result envelopes stored as content (builder runs) ----------------------


def test_result_envelope_preview_still_parses_and_keeps_the_surface():
    """A builder result row: {text (2 MB), a2ui (9 KB)} as content (measured
    on kasal-test2: the 2.7 MB session read was two such rows)."""
    import json

    surface = {"root": "r", "components": [{"id": "r", "text": "x" * 8000}]}
    content = json.dumps({"text": "line\n" * 400_000, "a2ui": surface})
    msg = _message(content)
    out = preview_message(msg, 20_000)
    assert out.content_truncated is True
    assert out.content_length == len(content)
    parsed = json.loads(out.content)
    assert parsed["text"] == ("line\n" * 400_000)[:20_000]
    assert parsed["a2ui"] == surface
    assert len(out.model_dump_json()) < 40_000
    assert len(msg.model_dump_json()) > 2_000_000


def test_envelope_value_larger_than_the_preview_is_left_out():
    import json

    content = json.dumps({"text": "t" * 50, "blob": ["b" * 5000]})
    out = preview_message(_message(content), 1000)
    assert json.loads(out.content) == {"text": "t" * 50}
    assert out.content_truncated is True


def test_content_that_only_looks_like_json_is_cut_as_a_prefix():
    content = "{not json " + "z" * 5000
    out = preview_message(_message(content), 100)
    assert out.content == content[:100]
    assert out.content_truncated is True
