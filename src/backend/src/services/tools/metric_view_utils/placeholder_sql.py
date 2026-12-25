"""SQL that is a placeholder for a person, not a translation. Pure functions, no I/O.

Config generation writes notes where it could not resolve something: a measure reference
it could not turn into SQL (``measure_resolutions``: ``base_expr: "TODO: fill SQL
expression"``), an override skeleton (``manual_overrides``: ``expr: "TODO: complex
measure ..."``). A translator that used such a note as SQL put it into a measure
(``SUM(x) - TODO: fill SQL expression``), and Unity Catalog refused the whole view. The
translator's last resort for a reference it cannot resolve, ``1 /* UNRESOLVED: [X] */``,
is valid SQL with a wrong value.

A measure whose SQL carries either is a gap, never part of a view: the YAML writer drops it
(``yaml_emitter``), and with it every measure that reads it, each with its reason
(``emitted_measures``). Text inside a string literal (``'TODO'`` as a value) is data, not a
placeholder.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

_MARKERS = (
    re.compile(r"\bTODO\b"),
    re.compile(r"/\*\s*UNRESOLVED\b", re.IGNORECASE),
)
_LITERAL = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"")

# The reason names the kind of note, not its text: the text in a view's comment would read as
# a placeholder left in the view.
REASON = "its SQL is a placeholder ({kind}), not a translation"
_KINDS = (
    "a note config generation left for a person",
    "an unresolved measure reference",
)


def _kind(sql: object) -> str:
    """Which placeholder ``sql`` carries outside its string literals; "" for none."""
    text = _LITERAL.sub("''", str(sql or ""))
    for marker, kind in zip(_MARKERS, _KINDS, strict=False):
        if marker.search(text):
            return kind
    return ""


def is_placeholder(sql: object) -> bool:
    return bool(_kind(sql))


def placeholder_reason(sql: object) -> str:
    """The skip reason of a measure whose SQL is a placeholder; "" for real SQL."""
    kind = _kind(sql)
    return REASON.format(kind=kind) if kind else ""


def usable_resolutions(resolutions: object) -> dict[str, dict]:
    """``measure_resolutions`` without the entries whose SQL is a placeholder: such a
    reference is unresolved, as if config generation had written nothing for it."""
    if not isinstance(resolutions, Mapping):
        return {}
    return {
        str(name): dict(entry)
        for name, entry in resolutions.items()
        if isinstance(entry, Mapping)
        and not is_placeholder(entry.get("base_expr"))
        and not any(is_placeholder(f) for f in entry.get("base_filters") or [])
    }
