"""Bounded previews of chat messages for list reads.

A single chat message can carry megabytes of content (a rendered answer or a
generated surface). List reads opt in to a preview so a session page does not
ship every body; the full message is fetched by id on demand.

A message's ``generation_result`` can be larger still: an assistant message
holds its whole A2UI surface there (``__chatmode.resultData``). A list read can
ask for that to be left out above a size, too; the small envelope fields that
say what the message is (its result type, run id, capability) stay.
"""

import json
from typing import Optional

from src.schemas.chat_history import ChatHistoryResponse

# The chat-mode envelope inside generation_result (see the frontend codec).
_ENVELOPE_KEY = "__chatmode"
# A value up to this size is metadata (an id, a type, a few attachment names)
# and stays in a stubbed generation_result.
_KEEP_VALUE_CHARS = 4096


# The answer fields of a result envelope stored as content (a builder run's
# final ``{"text": ..., "a2ui": ...}``); the client reads the answer from these.
_ANSWER_KEYS = ("text", "value", "result", "output")


def _preview_envelope(content: str, preview_chars: int) -> Optional[str]:
    """A cut copy of a JSON-object ``content`` that still parses, or None.

    A builder result is stored as a JSON envelope whose ``text`` can run to
    megabytes. A prefix cut would leave invalid JSON, so the client could read
    neither the answer nor the surface beside it. This cuts each answer string
    to ``preview_chars`` instead, keeps the other values (the A2UI surface) up
    to that size, and drops larger ones.
    """
    if not content.lstrip().startswith("{"):
        return None
    try:
        envelope = json.loads(content)
    except ValueError:
        return None
    if not isinstance(envelope, dict):
        return None
    cut: dict = {}
    for key, value in envelope.items():
        if key in _ANSWER_KEYS and isinstance(value, str):
            cut[key] = value[:preview_chars]
        elif _json_chars(value) <= preview_chars:
            cut[key] = value
    return json.dumps(cut, ensure_ascii=False)


def preview_message(
    message: ChatHistoryResponse, preview_chars: int
) -> ChatHistoryResponse:
    """Return ``message`` with ``content`` cut to ``preview_chars``.

    ``preview_chars`` of 0 (the default) returns the message unchanged. A
    truncated copy carries ``content_truncated=True`` and the full
    ``content_length`` so the client can offer "show full". Content that is a
    JSON object (a builder result envelope) is cut inside its answer fields so
    the preview still parses; other content is cut as a prefix.
    """
    if preview_chars <= 0 or len(message.content) <= preview_chars:
        return message
    preview = _preview_envelope(message.content, preview_chars)
    return message.model_copy(
        update={
            "content": (
                preview if preview is not None else message.content[:preview_chars]
            ),
            "content_truncated": True,
            "content_length": len(message.content),
        }
    )


def _json_chars(value: object) -> int:
    return len(
        json.dumps(value, default=str, separators=(",", ":"), ensure_ascii=False)
    )


def _small_values(values: dict) -> dict:
    return {k: v for k, v in values.items() if _json_chars(v) <= _KEEP_VALUE_CHARS}


def _stub_generation_result(generation_result: dict) -> dict:
    """``generation_result`` without its large values, envelope keys kept."""
    stub = {}
    for key, value in generation_result.items():
        if key == _ENVELOPE_KEY and isinstance(value, dict):
            stub[key] = _small_values(value)
        elif _json_chars(value) <= _KEEP_VALUE_CHARS:
            stub[key] = value
    return stub


def _is_trace_step(generation_result: dict) -> bool:
    # A trace step's payload labels and groups the run's activity rows; the
    # client cannot render a step without it, so it is never stubbed.
    envelope = generation_result.get(_ENVELOPE_KEY)
    return isinstance(envelope, dict) and envelope.get("resultType") == "trace"


def preview_generation_result(
    message: ChatHistoryResponse, result_preview_chars: int
) -> ChatHistoryResponse:
    """Return ``message`` with a ``generation_result`` over the limit stubbed.

    ``result_preview_chars`` of 0 (the default) returns the message unchanged,
    as does a result within the limit or a trace step. A stubbed copy keeps
    the small envelope fields, drops the large values (the A2UI surface, an
    uncapped step text) and sets ``generation_result_truncated`` and the full
    ``generation_result_length``. The stored row is never touched.
    """
    result: Optional[dict] = message.generation_result
    if result_preview_chars <= 0 or not result or _is_trace_step(result):
        return message
    length = _json_chars(result)
    if length <= result_preview_chars:
        return message
    return message.model_copy(
        update={
            "generation_result": _stub_generation_result(result),
            "generation_result_truncated": True,
            "generation_result_length": length,
        }
    )
