"""The sentinels a translation rule returns in place of a skip reason, and what they stand for.

A rule that translates a measure into a window, or into a window still to be placed, returns
the SQL and a sentinel where the skip reason goes. ``split_sentinel`` turns the sentinel into
the measure's window and its context removal, and returns the skip reason that is left (empty
for a sentinel). Pure functions: no I/O.

* ``__SAMEPERIODLASTYEAR__``: a same-period-last-year measure, a trailing twelve months window.
* ``__WINDOW__:order=...;range=...;semiadditive=...``: a latest-period measure (``dax_patterns``).
* ``__REMOVED__:[...]``: a CALCULATE that removes filter context (``context_removal``); the
  window is placed once the view's dimensions are known.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from . import dax_patterns

SAMEPERIODLASTYEAR = "__SAMEPERIODLASTYEAR__"
WINDOW_PREFIX = "__WINDOW__:"
REMOVED_PREFIX = "__REMOVED__:"


@dataclass(frozen=True)
class SentinelResult:
    """What a rule's skip reason meant: the window, the removed context, the reason left."""

    window_spec: dict | None = None
    removed_context: list[dict] = field(default_factory=list)
    skip_reason: str = ""


def is_sentinel(skip_reason: str | None) -> bool:
    """Whether a rule's skip reason is a sentinel (its SQL is not the measure as a whole)."""
    text = skip_reason or ""
    return text == SAMEPERIODLASTYEAR or text.startswith(
        (WINDOW_PREFIX, REMOVED_PREFIX)
    )


def split_sentinel(skip_reason: str) -> SentinelResult:
    """The window and the removed context of a rule's skip reason; the reason itself when it is
    not a sentinel."""
    if skip_reason == SAMEPERIODLASTYEAR:
        return SentinelResult(
            window_spec={
                "order": "fiscper",
                "range": "trailing 12 month",
                "semiadditive": "last",
            }
        )
    if skip_reason.startswith(WINDOW_PREFIX):
        # M11: a latest-period semi-additive measure.
        return SentinelResult(
            window_spec=dax_patterns.parse_window_sentinel(skip_reason)
        )
    if skip_reason.startswith(REMOVED_PREFIX):
        from .context_removal import parse_removed

        return SentinelResult(removed_context=parse_removed(skip_reason))
    return SentinelResult(skip_reason=skip_reason)
