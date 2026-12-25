"""String literals in KPI filter text, and their DAX form.

Filters are written SQL-style (``region = 'US'``), with a quote inside a value
doubled (``'O''Neil'``). The Power BI converter turns each into a DAX string,
where the quote is a double quote and one inside the value is doubled.
"""

from __future__ import annotations

import re
from typing import Callable

#: One SQL-style string literal: a ``''`` inside is a quote, not its end.
SQL_LITERAL = re.compile(r"'(?:[^']|'')*'")
#: One string literal of either kind, or a quoted DAX table name.
_ANY_LITERAL = re.compile(r"\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'")


def sql_string(value: str) -> str:
    """``value`` as a SQL-style filter literal."""
    return "'" + value.replace("'", "''") + "'"


def dax_string(value: str) -> str:
    """``value`` as a DAX string literal."""
    return '"' + value.replace('"', '""') + '"'


def dax_from_sql_literal(literal: str) -> str:
    """A SQL-style literal (quotes included) as the DAX string of the same text."""
    return dax_string(literal[1:-1].replace("''", "'"))


def sql_literals_to_dax(text: str) -> str:
    """``text`` with each SQL-style literal in it written as a DAX string."""
    return SQL_LITERAL.sub(lambda match: dax_from_sql_literal(match.group(0)), text)


def outside_literals(text: str, change: Callable[[str], str]) -> str:
    """``text`` with ``change`` applied only to what is not inside a literal, so a
    value such as ``"R AND D"`` keeps its words."""
    parts: list[str] = []
    end = 0
    for match in _ANY_LITERAL.finditer(text):
        parts += [change(text[end : match.start()]), match.group(0)]
        end = match.end()
    parts.append(change(text[end:]))
    return "".join(parts)
