"""Helpers shared by the ``pipeline_config`` seams: the HTTP response check and the display-name rule.

Split out of ``pipeline_config.py``. Stdlib and ``requests`` only, with no sibling import, so this
leaf also loads by file path: ``pipeline_config.py`` is loaded standalone by ``generate_config.py``'s
CLI fallback, and every sibling that needs these helpers imports them from here.
"""

from __future__ import annotations

import requests


def _check_response(resp: requests.Response, context: str = "") -> None:
    """Check HTTP response, raise with PBI error body on failure."""
    if resp.status_code >= 400:
        try:
            body = resp.json()
        except ValueError:
            body = resp.text
        raise RuntimeError(f"{context} HTTP {resp.status_code}: {body}")


def _humanize(name: str) -> str:
    """Turn a snake_case column name into a display name."""
    return name.replace("_", " ").title()
