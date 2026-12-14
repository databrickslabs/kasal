"""Bounded previews of chat messages for list reads.

A single chat message can carry megabytes of content (a rendered answer or a
generated surface). List reads opt in to a preview so a session page does not
ship every body; the full message is fetched by id on demand.
"""

from src.schemas.chat_history import ChatHistoryResponse


def preview_message(
    message: ChatHistoryResponse, preview_chars: int
) -> ChatHistoryResponse:
    """Return ``message`` with ``content`` cut to ``preview_chars``.

    ``preview_chars`` of 0 (the default) returns the message unchanged. A
    truncated copy carries ``content_truncated=True`` and the full
    ``content_length`` so the client can offer "show full".
    """
    if preview_chars <= 0 or len(message.content) <= preview_chars:
        return message
    return message.model_copy(
        update={
            "content": message.content[:preview_chars],
            "content_truncated": True,
            "content_length": len(message.content),
        }
    )
