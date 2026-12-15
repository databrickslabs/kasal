"""``source.<column>`` written the way the source spells the column.

A translator writes a fact column as the DAX spells it (``source.Y`` for ``Sales[Y]``), while the
source view projects it as ``y``. Databricks resolves the names case-insensitively, but the
writer's known-column check compares them as written, so the measure was dropped as naming a
column the fact does not have. ``spell_source_refs`` rewrites each ``source.<name>`` whose
name matches a known column case-insensitively to that column's spelling, so the check and the
YAML agree with the source.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

#: ``source.<name>`` not part of a longer name, and not a qualified ``x.source.<name>``.
_SOURCE_REF = re.compile(r"(?<![\w.`])source\.(\w+)\b")


def spellings(columns: Iterable[str]) -> dict[str, str]:
    """``{lower-case name: the column's spelling}`` for the columns of a source. Where a source
    lists both a name and its lower-case form, the one that is not all lower case is the
    spelling the source has."""
    out: dict[str, str] = {}
    for column in map(str, columns):
        key = column.lower()
        if key not in out or (out[key] == key and column != key):
            out[key] = column
    return out


def spell_source_refs(text: str, known: Mapping[str, str]) -> str:
    """``text`` with each ``source.<name>`` written as ``known`` spells that column (matched
    case-insensitively). A name ``known`` does not have is left as written."""
    if not text or "source." not in text or not known:
        return text

    def spelled(match: re.Match) -> str:
        name = match.group(1)
        spelling = known.get(name.lower())
        return f"source.{spelling}" if spelling and spelling != name else match.group(0)

    return _SOURCE_REF.sub(spelled, text)
