"""Compose Databricks SQL text from typed parts, so a raw string never lands in one.

The SDK runs the statements this module builds on a warehouse and in the
reference comparison. A name that comes from a file or a command line goes in
as a :class:`Name`, which quotes what needs quoting; text the SDK wrote goes in
as a :class:`Text`. Every field of :func:`compose` takes a :class:`Fragment`,
so a plain ``str`` is refused rather than pasted in.

::

    statement = compose(
        "SELECT {columns} FROM {source}",
        columns=join(Name(column, quote=True) for column in columns),
        source=Name(catalog, schema, table),
    )

``Name`` has two quoting modes:

- ``quote=None`` (default): a plain name (``[A-Za-z_][A-Za-z0-9_]*``) is written
  bare, exactly as an f-string wrote it; any other name is backtick-quoted, so
  a name with a space, backtick or semicolon cannot break out of the statement.
- ``quote=True``: always backtick-quoted (a name that was quoted before).
"""

from __future__ import annotations

import re
import string
from typing import Iterable

_PLAIN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_FORMATTER = string.Formatter()


class Fragment:
    """A piece of a statement that renders itself."""

    def render(self) -> str:
        raise NotImplementedError


class Text(Fragment):
    """Statement text the SDK wrote: a keyword list, a constant, a fixed fragment."""

    def __init__(self, text: str) -> None:
        if not isinstance(text, str):
            raise TypeError(f"Text() takes a str, not {type(text).__name__}")
        self._text = text

    def render(self) -> str:
        return self._text


class Name(Fragment):
    """A possibly dotted Databricks name: ``Name(catalog, schema, table)``."""

    def __init__(self, *parts: str, quote: bool | None = None) -> None:
        if not parts:
            raise ValueError("Name needs at least one part")
        for part in parts:
            if not isinstance(part, str) or not part or "\x00" in part:
                raise ValueError(f"Invalid SQL name part: {part!r}")
        self._parts = parts
        self._quote = quote

    def render(self) -> str:
        rendered = []
        for part in self._parts:
            plain = self._quote is None and _PLAIN_NAME.fullmatch(part) is not None
            if plain:
                rendered.append(part)
            else:
                rendered.append("`" + part.replace("`", "``") + "`")
        return ".".join(rendered)


def join(parts: Iterable[Fragment], separator: str = ", ") -> Text:
    """``parts`` rendered one after another, separated by ``separator``."""
    return Text(separator.join(part.render() for part in parts))


def compose(template: str, **parts: Fragment) -> Text:
    """Fill the ``{field}`` parts of a fixed statement template.

    Every field must be a :class:`Fragment`; a plain string raises ``TypeError``.
    """
    rendered: dict[str, str] = {}
    for _, field, _, _ in _FORMATTER.parse(template):
        if field is None or not field:
            continue
        if field not in parts:
            raise KeyError(f"Missing SQL part: {field!r}")
        value = parts[field]
        if not isinstance(value, Fragment):
            raise TypeError(
                f"SQL part {field!r} is {type(value).__name__}, not a Fragment: wrap "
                "a name in Name(), and SDK-written text in Text()"
            )
        rendered[field] = value.render()
    return Text(template.format(**rendered))
