"""The window of a translated measure, as one shape for every reader.

A measure's window is either one spec (a prior-year or previous-period measure, a semi-additive
latest-period measure) or a list of specs (a to-date total: cumulative over the month, and
``current`` over the year it resets in). Each spec is a mapping with ``order`` (the view
dimension), ``range`` and optionally ``offset`` and ``semiadditive``. The YAML carries the list
form for both.

Pure functions: no I/O.
"""

from __future__ import annotations

from collections.abc import Mapping


def specs(window: object) -> list[dict]:
    """The spec mappings of a window, as they are (mutating them changes the window). Empty
    when there is no window."""
    if isinstance(window, Mapping):
        return [window] if isinstance(window, dict) else [dict(window)]
    if isinstance(window, list):
        return [w for w in window if isinstance(w, dict)]
    return []


def orders(window: object) -> list[str]:
    """The dimensions the window's specs order by, in order."""
    return [str(s["order"]) for s in specs(window) if s.get("order")]


def is_offset(window: object) -> bool:
    """Whether a spec moves the window back (a prior-year or previous-period measure)."""
    return any(s.get("offset") is not None for s in specs(window))


def is_cumulative(window: object) -> bool:
    """Whether a spec accumulates from the start of its order (a to-date total)."""
    return any(str(s.get("range")) == "cumulative" for s in specs(window))


def reset_order(window: object) -> str:
    """The dimension a to-date total resets in: the last of its specs (``current``)."""
    names = orders(window)
    return names[-1] if names else ""
