"""A table whose Power Query combines other queries of the model, read as one SQL union.

``let Source = Table.Combine({q1, #"q 2", ...}), Filtered = Table.SelectRows(...) in ...``
has no SQL of its own: each member is a separate named query (a shared expression, not
loaded), typically a ``Value.NativeQuery`` with steps after it. The config generator used to
ship such a table's raw M, the generator found no source in it, and every measure on the
table was refused ("no source"). Here the members are read from the model's named
expressions and compiled with ``m_exact_steps``; the table is their ``UNION ALL`` with the
table's own steps applied, and nothing when any step of any member is not reproduced
exactly (the reason names the member and the step).

A model column whose type the extract gives as text is cast to ``STRING`` at the end, as
Power BI converts it when it loads the table. Without that, a member whose column is a
number (``0``) would be compared by Spark with the DAX literal ``"0000"`` after casting the
literal to a number (``0 = '0000'`` is true in Spark); in Power BI the text ``"0"`` does
not equal ``"0000"``. A number becomes text the way Spark writes it (``1.0`` for a double,
where Power BI writes ``1``).

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from .m_exact_steps import (
    CompileContext,
    NotExact,
    ParameterValue,
    Relation,
    compile_let,
    quote,
    ref_name,
    split_m,
)
from .m_text_literal import decode_m_text
from .mquery_let_evaluator import _skip_string
from .mquery_parser import strip_m_comments

_COMBINE = re.compile(r"\bTable\.Combine\s*\(\s*\{")
_PARAMETER = re.compile(
    r'^\s*(?P<v>"(?:[^"]|"")*"|-?\d+(?:\.\d+)?|null|true|false)\s*meta\s*\[[^\]]*'
    r"IsParameterQuery\s*=\s*true",
    re.IGNORECASE | re.DOTALL,
)
_MAX_DEPTH = 8


@dataclass(frozen=True)
class CombinedRead:
    """The SQL of a combined table, or why there is none.

    ``sql`` is None when a step is not reproduced; ``reason`` then says which.
    ``notes`` are assumptions the SQL makes (a null parameter read as no row limit)."""

    sql: str | None
    reason: str
    members: tuple[str, ...]
    notes: tuple[str, ...] = ()


def combines_queries(mquery: str) -> bool:
    """Whether the M calls ``Table.Combine`` on a list (the shape this module reads)."""
    return bool(_COMBINE.search(strip_m_comments(mquery or "")))


def m_parameter_values(
    expressions: Mapping[str, str] | None,
) -> dict[str, ParameterValue]:
    """``{name: value}`` of every parameter query: text, number, logical or None (null)."""
    values: dict[str, ParameterValue] = {}
    for name, expr in (expressions or {}).items():
        match = _PARAMETER.match(expr or "") if isinstance(expr, str) else None
        if not match:
            continue
        raw = match.group("v")
        if raw.startswith('"'):
            values[name] = decode_m_text(raw[1:-1])
        elif raw.lower() == "null":
            values[name] = None
        elif raw.lower() in ("true", "false"):
            values[name] = raw.lower() == "true"
        else:
            values[name] = float(raw)
    return values


def _members(mquery: str) -> tuple[str, ...]:
    """The names a ``Table.Combine({...})`` list refers to; () when an item is not a name
    (rows typed into the M, a computed table): that shape is the embedded-rows reader's.
    """
    text = strip_m_comments(mquery or "")
    match = _COMBINE.search(text)
    if not match:
        return ()
    end = _closing_brace(text, match.end())
    if end < 0:
        return ()
    names = [ref_name(item) for item in split_m(text[match.end() : end])]
    if not names or any(n is None for n in names):
        return ()
    return tuple(str(n) for n in names)


def _closing_brace(text: str, start: int) -> int:
    depth = 1
    i = start
    while i < len(text):
        ch = text[i]
        if ch == '"':
            i = _skip_string(text, i)
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


# Model column types (Admin Scanner ``dataType``) that the view applies; see the module doc.
_MODEL_TEXT_TYPES = {"string", "text"}


def _final_projection(rel: Relation, text_columns: Iterable[str]) -> str:
    text = {c.lower() for c in text_columns}
    items = [
        f"CAST({quote(c)} AS STRING) AS {quote(c)}" if c.lower() in text else quote(c)
        for c in rel.columns
    ]
    body = ",\n  ".join(items)
    return f"SELECT\n  {body}\nFROM (\n{rel.sql}\n) AS _combined"  # names back-quoted — nosemgrep: tmp.databricks.sql-injection.fstring-select


def read_combined_table(
    mquery: str,
    expressions: Mapping[str, str] | None,
    columns: Iterable[Mapping[str, object]] | None = None,
) -> CombinedRead | None:
    """The table's SQL when its M combines other queries; None for any other shape.

    ``expressions``: the model's named expressions (``{name: M}``), parameters included.
    ``columns``: the table's model columns (``{"name", "dataType"}``), for the text casts.
    """
    if not combines_queries(mquery):
        return None
    exprs = dict(expressions or {})
    members = _members(mquery)
    # Only a combine of the model's own queries: a list of local steps (``{Source,
    # Added}``) stays with the readers that handle it today.
    if not any(m in exprs for m in members):
        return None
    parameters = m_parameter_values(exprs)
    resolving: list[str] = []
    resolved: dict[str, Relation] = {}

    def external(name: str) -> Relation:
        if name in resolved:
            return resolved[name]
        if name in parameters:
            raise NotExact(f"{name} is a parameter, not a table")
        body = exprs.get(name)
        if not isinstance(body, str) or not body.strip():
            raise NotExact(f"{name} is not a query the model extract carries")
        if name in resolving or len(resolving) >= _MAX_DEPTH:
            raise NotExact(f"{name} refers back to itself")
        resolving.append(name)
        try:
            resolved[name] = compile_let(body, ctx)
        finally:
            resolving.pop()
        return resolved[name]

    ctx = CompileContext(parameters=parameters, external=external)
    try:
        rel = compile_let(mquery, ctx)
    except NotExact as exc:
        return CombinedRead(None, str(exc), members, tuple(ctx.notes))
    text_columns = [
        str(c.get("name") or "")
        for c in (columns or [])
        if str(c.get("dataType") or "").lower() in _MODEL_TEXT_TYPES
    ]
    return CombinedRead(
        _final_projection(rel, text_columns),
        "",
        members,
        tuple(dict.fromkeys(ctx.notes)),
    )
