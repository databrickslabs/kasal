"""Compose SQL statement text from typed parts, so a raw string never lands in one.

Values are never composed into a statement Kasal runs: pass them as bound
parameters (``:name`` for SQLAlchemy ``text()``, ``?`` / ``%s`` for DB-API).
This module covers what cannot be a parameter:

- names (table, column, schema, catalog), as :class:`Identifier`;
- statement fragments Kasal writes itself, as :class:`SQL`;
- values written into SQL that Kasal GENERATES for someone else to run (a
  metric view, a script returned to the user), as :class:`Literal`;
- SQL another author wrote that Kasal runs on purpose (a Genie space's example
  query), as :class:`AuthoredSQL`, behind a read-only guard.

::

    stmt = SQL("SELECT {cols} FROM {table} WHERE id = :id").format(
        cols=SQL(", ").join(Identifier(c) for c in columns),
        table=Identifier(schema, table_name),
    )
    await session.execute(text(stmt.render("postgresql")), {"id": record_id})

Every ``{}`` field takes a :class:`Composable`. A plain ``str`` raises
``TypeError``: putting text into a statement is a decision made by writing
``SQL(text)`` (a fragment Kasal wrote, or the output of another composer or an
escaping helper), ``Identifier(name)`` (validated, quoted when it has to be) or
``Literal(value)`` (escaped), never something that happens because a variable
was in scope. This is the composition model of ``psycopg.sql``, with one
renderer per dialect Kasal writes.

``Identifier`` has three quoting modes, so a converted call site keeps the text
it produced before:

- ``quote=None`` (default): a plain name (``[A-Za-z_][A-Za-z0-9_]*``) is written
  bare, exactly as an f-string wrote it; anything else is quoted, so a name with
  a space, quote or semicolon can no longer break out of the statement.
- ``quote=True``: always quoted (reserved words, names already quoted before).
- ``quote=False``: must be a plain name, else ``ValueError`` (the strict
  behaviour of :func:`src.utils.sql_identifiers.validate_identifier`).

Quoting a PostgreSQL name makes it case-sensitive, which is why plain names stay
bare by default.
"""

from __future__ import annotations

import math
import string
from typing import Iterable
from typing import Literal as TypingLiteral
from typing import Mapping, Sequence, Union

from src.utils.sql_identifiers import SAFE_IDENTIFIER_RE

Dialect = TypingLiteral["postgresql", "sqlite", "databricks"]

_IDENTIFIER_QUOTE: Mapping[str, str] = {
    "postgresql": '"',
    "sqlite": '"',
    "databricks": "`",
}
_FORMATTER = string.Formatter()


def _quote_char(dialect: Dialect) -> str:
    try:
        return _IDENTIFIER_QUOTE[dialect]
    except KeyError:
        raise ValueError(f"Unknown SQL dialect: {dialect!r}") from None


class Composable:
    """A piece of a statement that knows how to render itself."""

    def render(self, dialect: Dialect) -> str:
        raise NotImplementedError

    def __add__(self, other: "Composable") -> "Composed":
        if not isinstance(other, Composable):
            return NotImplemented
        return Composed([self, other])


class SQL(Composable):
    """Statement text written by Kasal: a literal in source, or composed output.

    Never wrap a value that came from outside (a request, a model, a database
    row) in ``SQL``; that is what :class:`Identifier` and :class:`Literal` are
    for.
    """

    def __init__(self, text: str) -> None:
        if not isinstance(text, str):
            raise TypeError(f"SQL() takes a str, not {type(text).__name__}")
        self._text = text

    def render(self, dialect: Dialect) -> str:
        _quote_char(dialect)
        return self._text

    def format(self, *args: Composable, **kwargs: Composable) -> "Composed":
        """Fill ``{}`` / ``{name}`` fields with composables (``{{`` is a brace)."""
        parts: list[Composable] = []
        auto = 0
        for literal, field, spec, conversion in _FORMATTER.parse(self._text):
            if literal:
                parts.append(SQL(literal))
            if field is None:
                continue
            if spec or conversion:
                raise ValueError(f"Format spec/conversion not supported: {{{field}}}")
            if field == "":
                if auto >= len(args):
                    raise IndexError("Not enough positional parts for SQL.format")
                value: object = args[auto]
                auto += 1
            elif field.isdigit():
                value = args[int(field)]
            else:
                if field not in kwargs:
                    raise KeyError(f"Missing SQL part: {field!r}")
                value = kwargs[field]
            parts.append(_require_composable(value, field or str(auto - 1)))
        return Composed(parts)

    def join(self, parts: Iterable[Composable]) -> "Composed":
        """``parts`` separated by this text (``SQL(", ").join(...)``)."""
        joined: list[Composable] = []
        for index, part in enumerate(parts):
            if index:
                joined.append(self)
            joined.append(_require_composable(part, str(index)))
        return Composed(joined)

    def __repr__(self) -> str:
        return f"SQL({self._text!r})"


class Identifier(Composable):
    """A possibly dotted name (``Identifier(catalog, schema, table)``)."""

    def __init__(self, *parts: str, quote: bool | None = None) -> None:
        if not parts:
            raise ValueError("Identifier needs at least one name")
        for part in parts:
            if not isinstance(part, str) or not part or "\x00" in part:
                raise ValueError(f"Invalid SQL identifier: {part!r}")
            if quote is False and not SAFE_IDENTIFIER_RE.fullmatch(part):
                raise ValueError(f"Invalid SQL identifier: {part!r}")
        self._parts: Sequence[str] = parts
        self._quote = quote

    def render(self, dialect: Dialect) -> str:
        mark = _quote_char(dialect)
        rendered = []
        for part in self._parts:
            bare = self._quote is False or (
                self._quote is None and SAFE_IDENTIFIER_RE.fullmatch(part)
            )
            rendered.append(
                part if bare else mark + part.replace(mark, mark + mark) + mark
            )
        return ".".join(rendered)

    def __repr__(self) -> str:
        return f"Identifier{tuple(self._parts)!r}"


class AuthoredSQL(Composable):
    """A statement or expression someone else wrote, which Kasal runs as given.

    Some features exist to run another author's SQL: the Genie space checks run
    a space's example queries and snippets to see whether they still work.
    Escaping cannot apply to that text, because the text is the statement.
    ``AuthoredSQL`` marks where such text enters a composed statement, so a
    reviewer can find each place.

    Composing it does NOT make it safe. Whoever executes the rendered statement
    must first pass the whole statement through a read-only guard
    (``metric_view_utils.sql_guard.is_read_only_view_body``) and refuse it when
    the guard fails.
    """

    def __init__(self, text: str) -> None:
        if not isinstance(text, str):
            raise TypeError(f"AuthoredSQL() takes a str, not {type(text).__name__}")
        if "\x00" in text:
            raise ValueError("Authored SQL cannot hold NUL")
        self._text = text

    def render(self, dialect: Dialect) -> str:
        _quote_char(dialect)
        return self._text

    def __repr__(self) -> str:
        return f"AuthoredSQL({self._text!r})"


LiteralValue = Union[str, int, float, bool, None]


class Literal(Composable):
    """A value written into GENERATED SQL text: NULL, TRUE/FALSE, a number, a string.

    For a statement Kasal executes, bind the value as a parameter instead.
    """

    def __init__(self, value: LiteralValue) -> None:
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"Not a finite SQL number: {value!r}")
        if isinstance(value, str) and "\x00" in value:
            raise ValueError("A SQL string literal cannot hold NUL")
        if value is not None and not isinstance(value, (str, int, float)):
            raise TypeError(f"Literal() takes str/int/float/bool/None, not {value!r}")
        self._value = value

    def render(self, dialect: Dialect) -> str:
        _quote_char(dialect)
        value = self._value
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float)):
            return repr(value)
        if dialect == "databricks":
            # Databricks SQL reads a backslash as an escape inside '...', and two
            # adjacent literals as one string: 'It''s' is "Its", so a quote is
            # written \' (checked on a warehouse: 'It\'s' is "It's").
            return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
        return "'" + value.replace("'", "''") + "'"

    def __repr__(self) -> str:
        return f"Literal({self._value!r})"


class Composed(Composable):
    """A sequence of composables rendered back to back."""

    def __init__(self, parts: Iterable[Composable]) -> None:
        self._parts = [
            _require_composable(part, str(i)) for i, part in enumerate(parts)
        ]

    def render(self, dialect: Dialect) -> str:
        return "".join(part.render(dialect) for part in self._parts)

    def join(self, parts: Iterable[Composable]) -> "Composed":
        """Like :meth:`SQL.join`, with this composed text as the separator."""
        joined: list[Composable] = []
        for index, part in enumerate(parts):
            if index:
                joined.append(self)
            joined.append(_require_composable(part, str(index)))
        return Composed(joined)

    def __repr__(self) -> str:
        return f"Composed({self._parts!r})"


def _require_composable(value: object, where: str) -> Composable:
    if isinstance(value, Composable):
        return value
    raise TypeError(
        f"SQL part {where!r} is {type(value).__name__}, not a Composable: wrap a "
        "name in Identifier(), a generated value in Literal(), or Kasal-written "
        "text in SQL()"
    )
