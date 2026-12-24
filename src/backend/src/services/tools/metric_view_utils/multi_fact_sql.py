"""SQL text helpers of the multi-fact views (``multi_fact_views.py``). Pure, no I/O.

A multi-fact view reads one combined source: a ``UNION ALL`` of its facts' rows, each row
tagged with its fact in the column ``TAG``. Every aggregate of a measure is restricted to the
rows of its own fact by a ``FILTER (WHERE source.<TAG> = '<fact>')`` clause, so the aggregate
sees exactly the rows it sees on the fact's own view, whatever it is (a sum, a distinct count,
a ``COUNT(*)``, a ``MAX``). This module finds the aggregate calls of a SQL expression, adds the
tag to them, lists the source columns an expression reads and writes the union.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from src.utils.sql_compose import Literal

#: The column of the combined source that names each row's fact.
TAG = "kasal_fact"

# Aggregate functions of Databricks SQL that a measure uses (MIN / MAX are aggregates only).
_AGGREGATES = (
    "SUM|COUNT|AVG|MEAN|MIN|MAX|MEDIAN|MODE|COUNT_IF|COUNTIF|ANY_VALUE|FIRST|LAST"
    "|FIRST_VALUE|LAST_VALUE|PERCENTILE|PERCENTILE_APPROX|APPROX_PERCENTILE"
    "|PERCENTILE_CONT|PERCENTILE_DISC|APPROX_COUNT_DISTINCT|STDDEV|STDDEV_POP"
    "|STDDEV_SAMP|STD|VARIANCE|VAR_POP|VAR_SAMP|COLLECT_SET|COLLECT_LIST|ARRAY_AGG"
    "|BOOL_AND|BOOL_OR|EVERY|MAX_BY|MIN_BY|PRODUCT|TRY_SUM|TRY_AVG|LISTAGG|STRING_AGG"
    "|BIT_AND|BIT_OR|BIT_XOR|KURTOSIS|SKEWNESS|CORR|COVAR_POP|COVAR_SAMP|REGR_\\w+"
)
_AGG_CALL = re.compile(rf"(?<![\w.`])({_AGGREGATES})\s*\(", re.IGNORECASE)
_MEASURE_CALL = re.compile(r"(?<![\w.`])MEASURE\s*\(", re.IGNORECASE)
_FILTER_WHERE = re.compile(r"\s*FILTER\s*\(\s*WHERE\b", re.IGNORECASE)
_OVER = re.compile(r"\s*OVER\b", re.IGNORECASE)
_SOURCE_REF = re.compile(r"(?<![\w.`])source\.(?:`([^`]+)`|(\w+))", re.IGNORECASE)
_ALIAS_REF = re.compile(r"(?<![\w.`])([A-Za-z_]\w*)\.(?:`[^`]+`|\w+)")
_BARE = re.compile(r"(?<![\w.`])(?:`([^`]+)`|([A-Za-z_]\w*))(?![\w`(])")
_MEASURE_REF = re.compile(
    r"(?<![\w.`])MEASURE\s*\(\s*(?:`([^`]+)`|([A-Za-z_]\w*))\s*\)", re.IGNORECASE
)
_TAG_VALUE = re.compile(rf"source\.{TAG}\s*=\s*'((?:[^']|'')*)'", re.IGNORECASE)
# SQL keywords that a bare identifier scan meets (``IS NULL``) and that name no column.
_KEYWORDS = frozenset({"null", "true", "false"})


def _close(sql: str, open_idx: int) -> int:
    """Index of the ``)`` that closes the ``(`` at ``open_idx`` (string- and
    backtick-aware), or -1."""
    depth = 0
    quote = ""
    i = open_idx
    while i < len(sql):
        ch = sql[i]
        if quote:
            if ch == quote:
                if i + 1 < len(sql) and sql[i + 1] == quote:
                    i += 2
                    continue
                quote = ""
        elif ch in "'\"`":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def _string_spans(sql: str) -> list[tuple[int, int]]:
    """``[start, end)`` of every quoted literal of ``sql`` (single or double quotes)."""
    spans: list[tuple[int, int]] = []
    i = 0
    while i < len(sql):
        ch = sql[i]
        if ch in "'\"":
            j = i + 1
            while j < len(sql):
                if sql[j] == ch:
                    if j + 1 < len(sql) and sql[j + 1] == ch:
                        j += 2
                        continue
                    break
                j += 1
            spans.append((i, j + 1))
            i = j + 1
        else:
            i += 1
    return spans


def _in_spans(pos: int, spans: Sequence[tuple[int, int]]) -> bool:
    return any(a <= pos < b for a, b in spans)


@dataclass(frozen=True)
class AggregateCall:
    """One aggregate call of a SQL text: the call itself (``start``..``end`` inclusive of its
    ``)``) and the ``FILTER (WHERE …)`` that follows it, if any (``filter_open``, the index of
    the ``(`` of FILTER, and ``filter_close``)."""

    start: int
    end: int
    filter_open: int = -1
    filter_close: int = -1

    def text(self, sql: str) -> str:
        last = self.filter_close if self.filter_close >= 0 else self.end
        return sql[self.start : last + 1]


def aggregate_calls(sql: str) -> list[AggregateCall]:
    """The top-level aggregate calls of ``sql`` outside ``MEASURE(...)`` and string literals,
    in order. A call followed by ``OVER`` is a window function, not an aggregate of the view,
    and is left out."""
    spans = _string_spans(sql)
    skip: list[tuple[int, int]] = []
    for m in _MEASURE_CALL.finditer(sql):
        close = _close(sql, m.end() - 1)
        if close > 0:
            skip.append((m.start(), close + 1))
    calls: list[AggregateCall] = []
    pos = 0
    for m in _AGG_CALL.finditer(sql):
        if m.start() < pos or _in_spans(m.start(), spans) or _in_spans(m.start(), skip):
            continue
        close = _close(sql, m.end() - 1)
        if close < 0:
            continue
        rest = sql[close + 1 :]
        if _OVER.match(rest):
            pos = close + 1
            continue
        filt = _FILTER_WHERE.match(rest)
        if filt:
            f_open = close + 1 + rest.index("(")
            f_close = _close(sql, f_open)
            if f_close > 0:
                calls.append(AggregateCall(m.start(), close, f_open, f_close))
                pos = f_close + 1
                continue
        calls.append(AggregateCall(m.start(), close))
        pos = close + 1
    return calls


def tag_condition(fact: str) -> str:
    """The predicate that keeps the rows of one fact."""
    return f"source.{TAG} = '{fact.replace(chr(39), chr(39) * 2)}'"


def is_tagged(text: str) -> bool:
    return re.search(rf"\b{TAG}\b", text) is not None


def tag_call(sql: str, call: AggregateCall, fact: str) -> str:
    """``sql`` with one aggregate call restricted to the rows of ``fact``."""
    cond = tag_condition(fact)
    if call.filter_open >= 0:
        where = re.match(r"\(\s*WHERE\b", sql[call.filter_open :], re.IGNORECASE)
        body_start = call.filter_open + (where.end() if where else 1)
        body = sql[body_start : call.filter_close].strip()
        return sql[:body_start] + f" ({body}) AND {cond}" + sql[call.filter_close :]
    return sql[: call.end + 1] + f" FILTER (WHERE {cond})" + sql[call.end + 1 :]


def tag_aggregates(sql: str, fact: str) -> str:
    """``sql`` with every aggregate call not yet tagged restricted to the rows of ``fact``.
    Calls are rewritten from the last to the first, so the earlier offsets stay valid.
    """
    for call in reversed(aggregate_calls(sql)):
        if not is_tagged(call.text(sql)):
            sql = tag_call(sql, call, fact)
    return sql


def source_columns(text: str) -> set[str]:
    """The columns ``text`` reads as ``source.<col>``."""
    return {m.group(1) or m.group(2) for m in _SOURCE_REF.finditer(text)}


def alias_refs(text: str) -> set[str]:
    """The qualifiers of ``text``'s ``<alias>.<col>`` references, ``source`` excluded and
    names inside string literals ignored."""
    spans = _string_spans(text)
    return {
        m.group(1)
        for m in _ALIAS_REF.finditer(text)
        if m.group(1).lower() != "source" and not _in_spans(m.start(), spans)
    }


def bare_names(text: str) -> set[str]:
    """The unqualified identifiers of ``text`` (outside string literals), lower case. A bare
    SQL keyword (``IS NULL``) is not a name, unless it is backticked."""
    spans = _string_spans(text)
    return {
        (m.group(1) or m.group(2)).lower()
        for m in _BARE.finditer(text)
        if not _in_spans(m.start(), spans)
        and (m.group(1) or m.group(2).lower() not in _KEYWORDS)
    }


def aggregate_fact(call_text: str) -> str | None:
    """The fact a tagged aggregate reads (its ``FILTER (WHERE source.<TAG> = '<fact>')``), or
    None when the aggregate is not tagged."""
    m = _TAG_VALUE.search(call_text)
    return m.group(1).replace("''", "'") if m else None


def source_reads(text: str) -> set[str]:
    """The lower-case fact columns ``text`` reads as ``source.<col>``. The union's tag and the
    generator's own helper columns (``_kasal_*``: the calendar row marker, the calendar key)
    are not fact columns and are left out."""
    return {
        c.lower()
        for c in source_columns(text)
        if c.lower() != TAG.lower() and not c.lower().startswith("_kasal_")
    }


def measure_refs(sql: str) -> list[str]:
    """The measures ``sql`` reads with ``MEASURE(name)``, in order."""
    return [m.group(1) or m.group(2) for m in _MEASURE_REF.finditer(sql)]


def rename_alias(text: str, old: str, new: str) -> str:
    """``text`` with the qualifier ``old.`` written ``new.`` (outside string literals)."""
    spans = _string_spans(text)
    pattern = re.compile(rf"(?<![\w.`]){re.escape(old)}\.", re.IGNORECASE)
    out, pos = [], 0
    for m in pattern.finditer(text):
        if _in_spans(m.start(), spans):
            continue
        out.append(text[pos : m.start()] + f"{new}.")
        pos = m.end()
    out.append(text[pos:])
    return "".join(out)


def replace_source_refs(text: str, names: Mapping[str, str]) -> str:
    """``text`` with each ``source.<col>`` whose column is in ``names`` read as
    ``source.<names[col]>``."""

    def sub(m: re.Match[str]) -> str:
        col = m.group(1) or m.group(2)
        new = names.get(col)
        return m.group(0) if new is None else f"source.{new}"

    return _SOURCE_REF.sub(sub, text)


def spell_source_refs(text: str, order: Iterable[str]) -> str:
    """``text`` with each ``source.<col>`` written as the union's own spelling of ``col``.

    The translator may write a column as the DAX names it (``source.Y``) while the union
    projects the fact's spelling (``y``); the writer checks the names case-sensitively, so
    such a measure is dropped as reading a column the view does not have. A reference with
    no union column of that name (any case) is left as it is.
    """
    names = {c.lower(): c for c in order}

    def sub(m: re.Match[str]) -> str:
        own = names.get((m.group(1) or m.group(2)).lower())
        if own is None or not re.fullmatch(r"\w+", own):
            return m.group(0)
        return f"source.{own}"

    return _SOURCE_REF.sub(sub, text)


def quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


@dataclass(frozen=True)
class Arm:
    """One fact's part of the union: its tag, what it reads (a table name or a query) and the
    filter its view applies, and per union column the fact's own column (None: NULL).

    ``via`` maps a union column read through a snowflake chain to the parent alias it is read
    from, and ``parents`` holds that parent's LEFT OUTER join, written inside the arm.
    """

    fact: str
    table: str
    query: str
    where: str
    columns: Mapping[str, str | None]
    via: Mapping[str, str] = field(default_factory=dict)
    parents: Sequence[str] = ()


def union_sql(arms: Iterable[Arm], order: Sequence[str]) -> str:
    """The combined source: one ``SELECT`` per fact, the union columns in ``order``."""
    parts: list[str] = []
    for arm in arms:
        tag = Literal(arm.fact.replace("\x00", "")).render("databricks")
        select = [f"{tag} AS {TAG}"]
        for out in order:
            own = arm.columns.get(out)
            if not own:
                select.append(f"NULL AS {quote(out)}")
            elif out in arm.via:
                select.append(f"{arm.via[out]}.{quote(own)} AS {quote(out)}")
            else:
                select.append(f"f.{quote(own)} AS {quote(out)}")
        source = f"({arm.query}) AS f" if arm.query else f"{arm.table} AS f"
        text = "SELECT\n  " + ",\n  ".join(select) + f"\nFROM {source}"
        for parent in arm.parents:
            text += f"\n{parent}"
        if arm.where:
            text += f"\nWHERE {arm.where}"
        parts.append(text)
    return "\nUNION ALL\n".join(parts)
