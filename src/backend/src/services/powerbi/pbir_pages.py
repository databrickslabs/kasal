"""The page list of a PBIR report definition (``definition/pages/pages.json``).

``pages.json`` is not a page: it names the pages in the order the report shows them
(``pageOrder``). A page's own ``page.json`` carries no position, so without this file every
page has the same rank and the report order is lost.
"""

from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Mapping, Sequence

PAGES_METADATA = "pages.json"


def is_pages_metadata(path: str) -> bool:
    """True for the ``pages.json`` part, which lists pages and is none itself."""
    return path.lower().rsplit("/", 1)[-1] == PAGES_METADATA


def page_order(report_parts: Sequence[Mapping[str, object]]) -> dict[str, int]:
    """``{page id: position}`` from ``pages.json``; empty when the definition has none."""
    for part in report_parts:
        if not is_pages_metadata(str(part.get("path") or "")):
            continue
        try:
            text = base64.b64decode(str(part.get("payload") or "")).decode("utf-8")
            listed = json.loads(text).get("pageOrder")
        except (binascii.Error, ValueError, AttributeError):
            return {}
        if isinstance(listed, list):
            return {str(page): index for index, page in enumerate(listed)}
    return {}
