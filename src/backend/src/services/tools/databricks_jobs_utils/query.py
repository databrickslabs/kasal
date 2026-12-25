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


def build_request_url(
    host: object,
    method: str,
    endpoint: str,
    data: Mapping[str, object] | None,
    params: Mapping[str, object] | None,
) -> tuple[str, Mapping[str, object] | None]:
    """The URL for one Jobs API call and the JSON body to send with it.

    A GET has no body: its ``data`` is sent as query parameters when no
    ``params`` are given. Every other method sends ``data`` as the JSON body.
    """
    url = f"https://{host}{endpoint}"
    json_body: Mapping[str, object] | None = None
    if method.upper() == "GET":
        if data and not params:
            params = data
    else:
        json_body = data
    query_string = encode_query(params or {})
    if query_string:
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}{query_string}"
    return url, json_body
