"""How each SQL dialect writes a string literal."""

from __future__ import annotations

import re

from src.utils.sql_compose import Literal

from ..models import SQLDialect


def string_literal(value: object, dialect: SQLDialect) -> str:
    """``value`` as a single-quoted string literal of ``dialect``.

    ANSI SQL doubles a quote. Databricks reads ``''`` as the end of one literal
    and the start of the next (``'It''s'`` is ``Its``) and a backslash as an
    escape, so the composer writes both with a backslash there. NUL is dropped:
    no SQL text can hold it.
    """
    text = str(value).replace("\x00", "")
    if dialect == SQLDialect.DATABRICKS:
        return Literal(text).render("databricks")
    return "'" + text.replace("'", "''") + "'"


def substitute(pattern: str, text: str, target: str, flags: int = 0) -> str:
    """``target`` with each match of ``pattern`` replaced by ``text`` as written.

    Given a string, ``re.sub`` reads a backslash in it as an escape or a group
    reference (``\1``), and a Databricks literal carries backslashes.
    """
    return re.sub(pattern, lambda _match: text, target, flags=flags)
