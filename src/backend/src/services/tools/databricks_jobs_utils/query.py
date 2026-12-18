"""Query-string encoding for the Jobs REST API."""

from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import urlencode


def _query_value(value: object) -> object:
    # ``urlencode`` writes Python's ``True``/``False``; the Jobs API only reads
    # the lowercase JSON spelling and silently ignores anything else (a list
    # with ``expand_tasks=True`` comes back without tasks).
    if isinstance(value, bool):
        return "true" if value else "false"
    return value


def encode_query(params: Mapping[str, object]) -> str:
    """``params`` as a query string: ``None`` values dropped, booleans lowercase."""
    return urlencode(
        {key: _query_value(value) for key, value in params.items() if value is not None}
    )
