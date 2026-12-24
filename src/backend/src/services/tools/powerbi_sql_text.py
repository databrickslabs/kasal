"""Text helpers for the field-parameter SQL export (Databricks SQL).

The export is a script a user runs on a warehouse. Its names and values come
from a semantic model an untrusted party may author, so they reach the text only
through the composer (names) or the escapers here (string and integer values).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Mapping, Optional

from src.utils.sql_compose import SQL, Composable, Dialect, Identifier, Literal

DIALECT: Dialect = "databricks"
_LINE_BREAKS = re.compile(r"[\x00-\x1f\x7f\x85\u2028\u2029]")


def sql_literal(value: object) -> str:
    """Safe single-quoted SQL string literal for PBI-sourced values.

    SECURITY: field-parameter/calc-group/measure names, labels and table names
    come from a semantic model an untrusted party may author, and are emitted into
    CREATE/INSERT DDL the user runs against Databricks. The composer escapes the
    backslash and the quote the way Databricks reads them, and NUL is dropped, so
    a crafted label cannot break out of the literal.
    """
    return Literal(str(value).replace("\x00", "")).render(DIALECT)


def one_line_literal(value: object) -> str:
    """``sql_literal`` with each line break written ``\\n``, so a row stays on one line.

    Escaping comes first, so ``\\n`` in the result can only be a line break, and
    Databricks reads it back as one: the stored text is the text as written.
    """
    return sql_literal(value).replace("\n", "\\n")


def sql_int(value: object, default: int = 0) -> int:
    """Coerce a PBI-sourced numeric field to int (it is written UNQUOTED)."""
    if not isinstance(value, (int, float, str)):
        return default
    try:
        return int(value)
    except ValueError:
        return default


#: One record of the semantic model as the parsers return it (JSON-shaped).
Row = Mapping[str, object]


def items_of(row: Row) -> list[Row]:
    """The ``items`` of a parsed field parameter or calculation group, as records."""
    raw = row.get("items")
    if not isinstance(raw, list):
        return []
    return [item for item in raw if isinstance(item, Mapping)]


def optional_text(value: object) -> Optional[str]:
    """A text field or None."""
    return value if isinstance(value, str) else None


def values_row(*values: str) -> str:
    """One ``VALUES`` tuple from already-escaped values."""
    return "(" + ", ".join(values) + ")"


def comment_text(text: str) -> str:
    """``text`` on one line, for a ``--`` comment.

    A line break inside a name would end the comment early and leave the rest of
    the name to run as SQL, so every control character is blanked.
    """
    return _LINE_BREAKS.sub(" ", text)


def stmt(template: str, **parts: Composable) -> str:
    """A statement line: ``template`` with its ``{}`` names/parts, rendered."""
    return SQL(template).format(**parts).render(DIALECT)


def comment(template: str, **parts: Composable) -> str:
    """A ``--`` comment line whose ``{}`` parts are names, kept to one line."""
    return comment_text(SQL(template).format(**parts).render(DIALECT))


@dataclass(frozen=True)
class Target:
    """The catalog and schema the export creates its objects in."""

    catalog: str
    schema: str

    def object(self, name: str) -> Identifier:
        """``catalog.schema.name``; each part is quoted only when it has to be.

        A line break in a part is not a name Power BI or Databricks would keep,
        so it becomes a space: the export then never spans lines in a name.
        """
        return Identifier(
            *(comment_text(part) for part in (self.catalog, self.schema, name))
        )
