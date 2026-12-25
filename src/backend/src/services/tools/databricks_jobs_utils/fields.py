"""Narrowing for the decoded JSON of the Jobs API.

Objects are read as ``Mapping[str, object]`` and arrays as lists, so the
formatters never need ``Any`` to walk a response. A field that is absent, or
of the wrong JSON type, reads as empty.
"""

from __future__ import annotations

from collections.abc import Mapping


def as_object(value: object) -> Mapping[str, object]:
    """``value`` if it is a JSON object, else an empty object."""
    return value if isinstance(value, Mapping) else {}


def as_objects(value: object) -> list[Mapping[str, object]]:
    """The JSON objects of a JSON array; other elements, and non-arrays, are skipped."""
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, Mapping)]


def as_list(value: object) -> list[object]:
    """``value`` if it is a JSON array, else an empty list."""
    return value if isinstance(value, list) else []
