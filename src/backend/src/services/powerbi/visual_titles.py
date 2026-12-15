"""Titles of Power BI visuals, read from the report definition (PBIR and PBIR-Legacy).

A title is a container object of the visual, ``title``, whose properties are expressions. A
literal is written as ``{"expr": {"Literal": {"Value": "..."}}}``:

    "visualContainerObjects": {"title": [{"properties": {
        "show": {"expr": {"Literal": {"Value": "true"}}},
        "text": {"expr": {"Literal": {"Value": "'Sales by region'"}}}}}]}

A string literal is single-quoted and an apostrophe inside it is doubled. In PBIR the container
objects sit under ``visual`` in ``visual.json``. In a PBIR-Legacy ``report.json`` they sit under
``singleVisual.vcObjects`` of the visual's ``config``. Both shapes are read here.

Resolution, in order:

1. ``show`` false: the visual has no title (``hidden``).
2. A title text the author set: that text (``explicit``).
3. Power BI's automatic title, built from the fields: ``<Measure> by <Dimension>`` (``auto``).
4. Nothing: an empty text (``none``); the caller keeps its own fallback.

Pure: no I/O. The mapping is the one stated in the feature request; Power BI's exact automatic
wording is not in the public schemas, so the ``auto`` text is an approximation of it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

_Json = Mapping[str, object]


@dataclass(frozen=True)
class VisualTitle:
    """The title a visual shows: ``text`` is empty when it shows none."""

    text: str
    shown: bool
    source: str  # "explicit" | "hidden" | "auto" | "none"


def _as_dict(value: object) -> _Json:
    return value if isinstance(value, Mapping) else {}


def _holders(config: _Json) -> list[_Json]:
    """Every place a visual's container objects can sit, PBIR first."""
    visual = _as_dict(config.get("visual"))
    single = _as_dict(config.get("singleVisual"))
    candidates = (
        visual.get("visualContainerObjects"),
        single.get("vcObjects"),
        config.get("visualContainerObjects"),
        config.get("vcObjects"),
    )
    return [c for c in candidates if isinstance(c, Mapping)]


def _literal(node: object) -> str | None:
    """The ``Literal.Value`` string of an expression property, or ``None``."""
    expr = _as_dict(_as_dict(node).get("expr"))
    value = _as_dict(expr.get("Literal")).get("Value")
    return value if isinstance(value, str) else None


def _title_properties(config: _Json) -> _Json | None:
    for holder in _holders(config):
        entries = holder.get("title")
        if not isinstance(entries, list):
            continue
        for entry in entries:
            props = _as_dict(_as_dict(entry).get("properties"))
            if props:
                return props
    return None


def _unquote(value: str) -> str:
    """Strip the quotes of a single-quoted string literal and undouble its apostrophes."""
    if len(value) >= 2 and value[0] == value[-1] == "'":
        return value[1:-1].replace("''", "'")
    return value


def explicit_title(config: _Json) -> VisualTitle | None:
    """The title the author set, ``hidden`` when it is switched off, or ``None``."""
    props = _title_properties(config)
    if props is None:
        return None
    show = _literal(props.get("show"))
    if show is not None and show.strip().lower() == "false":
        return VisualTitle("", False, "hidden")
    raw = _literal(props.get("text"))
    text = _unquote(raw).strip() if raw else ""
    return VisualTitle(text, True, "explicit") if text else None


def _field_name(name: str) -> str:
    """A field as Power BI names it: the part after the table, ``Store.region`` -> ``region``."""
    return name.split(".")[-1].strip()


def auto_title(measures: Sequence[str], columns: Sequence[str]) -> str:
    """Power BI's automatic title for the fields of a visual, or ``""`` without fields.

    ``Sales Amount`` -> ``Sales Amount``; ``Sales Amount`` + ``Store.region`` -> ``Sales Amount
    by region``; several measures are listed with commas and a final `` and ``.
    """
    measure_names = [_field_name(m) for m in measures if m]
    column_names = [_field_name(c) for c in columns if c]
    if measure_names:
        head = measure_names[-1]
        if len(measure_names) > 1:
            head = f"{', '.join(measure_names[:-1])} and {head}"
        return f"{head} by {column_names[0]}" if column_names else head
    return ", ".join(column_names)


def resolve_title(
    config: _Json, measures: Sequence[str], columns: Sequence[str]
) -> VisualTitle:
    """The title a visual shows, by the order in the module docstring."""
    explicit = explicit_title(config)
    if explicit is not None:
        return explicit
    text = auto_title(measures, columns)
    if text:
        return VisualTitle(text, True, "auto")
    return VisualTitle("", True, "none")
