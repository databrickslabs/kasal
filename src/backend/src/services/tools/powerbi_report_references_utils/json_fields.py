"""Narrowing for the decoded JSON of a report definition.

A definition part is ``{"path": ..., "payload": <base64 JSON>}``. Objects are read
as ``Mapping[str, object]``, arrays as lists and names as text, so the parsers
never need ``Any`` to walk a payload. A field that is absent, or of the wrong JSON
type, reads as empty.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping, Sequence


def as_object(value: object) -> Mapping[str, object]:
    """``value`` if it is a JSON object, else an empty object."""
    return value if isinstance(value, dict) else {}


def as_list(value: object) -> list[object]:
    """``value`` if it is a JSON array, else an empty list."""
    return value if isinstance(value, list) else []


def as_text(value: object, default: str = "") -> str:
    """``value`` if it is a string, else ``default``."""
    return value if isinstance(value, str) else default


def as_id(value: object) -> str:
    """A page or visual id as text: a string as is, an integer in decimal, else ""."""
    if isinstance(value, str):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return ""


def text_list(value: object) -> list[str]:
    """The strings of a list (a reference's measures, tables or columns)."""
    if not isinstance(value, (list, tuple)):
        return []
    return [item for item in value if isinstance(item, str)]


def part_path(part: Mapping[str, object]) -> str:
    """The path of a definition part ("" when it has none)."""
    return as_text(part.get("path"))


def decode_part(part: Mapping[str, object]) -> Mapping[str, object]:
    """The JSON object in a part's base64 payload.

    Raises ``ValueError`` (``json.JSONDecodeError`` included) when the payload is
    not base64 JSON, or holds JSON that is not an object.
    """
    payload = part.get("payload")
    raw = payload if isinstance(payload, (str, bytes)) else ""
    data = json.loads(base64.b64decode(raw).decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{part_path(part)} does not hold a JSON object")
    return data


def segment_after(path_parts: Sequence[str], names: Sequence[str]) -> str | None:
    """The path segment after the first of ``names`` found in the path.

    ``None`` when no name is in the path, or the name is the last segment.
    """
    for name in names:
        if name in path_parts:
            index = path_parts.index(name) + 1
            return path_parts[index] if index < len(path_parts) else None
    return None


def embedded_pages(report: Mapping[str, object]) -> list[object]:
    """The page list of a legacy report.json: ``pages``, ``sections`` or ``reportPages``.

    The first key present wins; empty when it is not a list.
    """
    for key in ("pages", "sections", "reportPages"):
        if key in report:
            return as_list(report[key])
    return []
