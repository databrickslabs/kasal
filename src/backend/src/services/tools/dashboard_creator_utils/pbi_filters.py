"""Power BI report filters (the semantic-query ``filter`` object of PBIR) as SQL predicates.

A filter in a report definition or a bookmark is ``{"From": [{"Name", "Entity"}],
"Where": [{"Condition": ...}]}``. The conditions translated here are the ones a basic or
advanced filter and a slicer selection produce on a column:

* ``In`` on one column with literal values (``NULL`` among them becomes ``IS NULL``),
* ``Comparison`` (equal, greater, greater or equal, less, less or equal) with a literal,
* ``Between`` with literal bounds,
* ``Not`` around an ``In`` or an equality (blank rows are kept, as Power BI keeps them),
* ``And`` / ``Or`` of the above.

Everything else (Top N, relative dates, text search, filters on measures or hierarchy
levels, tuples of columns) raises :class:`UnsupportedFilter` with the reason to report.

A predicate is SQL text with column placeholders. ``render`` fills them with the metric view
dimension each column resolves to, and returns None when a column has no dimension.

A predicate that is nothing but a choice of text values of one column also carries that
choice (``selection``): it is what a filter widget can hold as its default value, so a
bookmark with only such filters can be rebuilt as an interactive page.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace

_COMPARISON = {0: "=", 1: ">", 2: ">=", 3: "<", 4: "<="}
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?")
_DATETIME = re.compile(
    r"datetime'(\d{4}-\d{2}-\d{2})(?:T(\d{2}:\d{2}:\d{2})(?:\.\d{1,7})?)?'"
)
NULL = "NULL"


class UnsupportedFilter(ValueError):
    """The filter cannot be expressed as a predicate on dimensions; the message says why."""


@dataclass(frozen=True)
class Column:
    table: str
    name: str

    def __str__(self) -> str:
        return f"{self.table}[{self.name}]"


@dataclass(frozen=True)
class Selection:
    """Text values chosen on one column: the state a filter widget can be pre-set to."""

    column: Column
    values: tuple[str, ...]


@dataclass(frozen=True)
class Predicate:
    """SQL text interleaved with the columns it tests."""

    parts: tuple[str | Column, ...]
    #: Set when the predicate is exactly "column is one of these text values".
    selection: Selection | None = None

    @property
    def columns(self) -> list[Column]:
        found: list[Column] = []
        for part in self.parts:
            if isinstance(part, Column) and part not in found:
                found.append(part)
        return found

    def render(self, resolve: Callable[[Column], str | None]) -> str | None:
        """The predicate on the dimensions ``resolve`` gives; None if a column has none."""
        out: list[str] = []
        for part in self.parts:
            if isinstance(part, Column):
                dimension = resolve(part)
                if not dimension:
                    return None
                out.append("`" + dimension.replace("`", "``") + "`")
            else:
                out.append(part)
        return "".join(out)

    def describe(self) -> str:
        return "".join(str(part) for part in self.parts)


def _obj(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _join(*parts: str | Column | Predicate) -> Predicate:
    flat: list[str | Column] = []
    for part in parts:
        flat.extend(part.parts if isinstance(part, Predicate) else [part])
    return Predicate(tuple(flat))


def literal_sql(value: object) -> str:
    """A Power BI literal (``'text'``, ``12L``, ``1.5D``, ``true``, ``null``,
    ``datetime'...'``) as a SQL literal."""
    text = value.strip() if isinstance(value, str) else ""
    if len(text) >= 2 and text[0] == "'" and text[-1] == "'":
        plain = text[1:-1].replace("''", "'")
        return "'" + plain.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if text.lower() == "null":
        return NULL
    if text.lower() in ("true", "false"):
        return text.upper()
    number = text[:-1] if text[-1:] in ("L", "D", "M") else text
    if _NUMBER.fullmatch(number):
        return number
    moment = _DATETIME.fullmatch(text)
    if moment:
        return f"TIMESTAMP'{moment.group(1)} {moment.group(2) or '00:00:00'}'"
    raise UnsupportedFilter(f"value {text[:40]!r} is not a literal")


def _text(node: object) -> str | None:
    """The plain text of a text literal node; None for any other literal."""
    value = _obj(_obj(node).get("Literal")).get("Value")
    text = value.strip() if isinstance(value, str) else ""
    if len(text) >= 2 and text[0] == "'" and text[-1] == "'":
        return text[1:-1].replace("''", "'")
    return None


def _chosen(column: Column, nodes: list[object]) -> Selection | None:
    """The selection of ``nodes`` on ``column`` when every one is a text literal."""
    texts = [_text(node) for node in nodes]
    if not texts or any(text is None for text in texts):
        return None
    return Selection(column, tuple(text for text in texts if text is not None))


def _literal(node: object) -> str:
    inner = _obj(_obj(node).get("Literal"))
    if "Value" not in inner:
        kind = next(iter(_obj(node)), "expression")
        raise UnsupportedFilter(f"compares with a {kind} value, not a literal")
    return literal_sql(inner["Value"])


def _column(node: object, aliases: Mapping[str, str]) -> Column:
    column = _obj(_obj(node).get("Column"))
    if not column:
        kind = next(iter(_obj(node)), "expression")
        raise UnsupportedFilter(f"filters on a {kind}, not a column")
    source = _obj(_obj(column.get("Expression")).get("SourceRef"))
    table = source.get("Entity") or aliases.get(str(source.get("Source")), "")
    name = column.get("Property")
    if not isinstance(name, str) or not name:
        raise UnsupportedFilter("column reference without a name")
    return Column(str(table or ""), name)


def _in(
    node: Mapping[str, object], aliases: Mapping[str, str], negate: bool
) -> Predicate:
    expressions = node.get("Expressions")
    rows = node.get("Values")
    if not isinstance(expressions, list) or len(expressions) != 1:
        raise UnsupportedFilter("selection over several columns")
    if not isinstance(rows, list) or not rows:
        raise UnsupportedFilter("selection without literal values")
    column = _column(expressions[0], aliases)
    nodes = [row[0] if isinstance(row, list) and row else None for row in rows]
    values = [_literal(node) for node in nodes]
    plain = [v for v in values if v != NULL]
    has_null = len(plain) != len(values)
    listed = ", ".join(plain)
    if negate:
        if not plain:
            return _join(column, " IS NOT NULL")
        if has_null:
            return _join(column, f" NOT IN ({listed})")
        return _join("(", column, f" NOT IN ({listed}) OR ", column, " IS NULL)")
    if not plain:
        return _join(column, " IS NULL")
    if has_null:
        return _join("(", column, f" IN ({listed}) OR ", column, " IS NULL)")
    return replace(_join(column, f" IN ({listed})"), selection=_chosen(column, nodes))


def _comparison(
    node: Mapping[str, object], aliases: Mapping[str, str], negate: bool
) -> Predicate:
    kind = node.get("ComparisonKind", 0)
    operator = _COMPARISON.get(kind if isinstance(kind, int) else -1)
    if operator is None:
        raise UnsupportedFilter(f"comparison kind {kind!r}")
    column = _column(node.get("Left"), aliases)
    value = _literal(node.get("Right"))
    if negate and operator != "=":
        raise UnsupportedFilter("negated range comparison")
    if value == NULL:
        if operator != "=":
            raise UnsupportedFilter("range comparison with blank")
        return _join(column, " IS NOT NULL" if negate else " IS NULL")
    if negate:
        return _join("(", column, f" <> {value} OR ", column, " IS NULL)")
    predicate = _join(column, f" {operator} {value}")
    if operator == "=":
        return replace(predicate, selection=_chosen(column, [node.get("Right")]))
    return predicate


def _condition(
    node: object, aliases: Mapping[str, str], negate: bool = False
) -> Predicate:
    condition = _obj(node)
    if "In" in condition:
        return _in(_obj(condition["In"]), aliases, negate)
    if "Comparison" in condition:
        return _comparison(_obj(condition["Comparison"]), aliases, negate)
    if "Not" in condition:
        if negate:
            raise UnsupportedFilter("nested negation")
        return _condition(_obj(condition["Not"]).get("Expression"), aliases, True)
    if negate:
        raise UnsupportedFilter("negation of a compound condition")
    for key, word in (("And", " AND "), ("Or", " OR ")):
        if key in condition:
            pair = _obj(condition[key])
            left = _condition(pair.get("Left"), aliases)
            right = _condition(pair.get("Right"), aliases)
            return _join("(", left, word, right, ")")
    if "Between" in condition:
        between = _obj(condition["Between"])
        column = _column(between.get("Expression"), aliases)
        low, high = _literal(between.get("LowerBound")), _literal(
            between.get("UpperBound")
        )
        if NULL in (low, high):
            raise UnsupportedFilter("range with a blank bound")
        return _join(column, f" BETWEEN {low} AND {high}")
    kind = next(iter(condition), "empty")
    raise UnsupportedFilter(f"{kind} condition")


def parse_filter(filter_object: object) -> Predicate | None:
    """The predicate of a PBIR ``filter`` object; None when it restricts nothing.

    Raises :class:`UnsupportedFilter` when a condition cannot be translated.
    """
    body = _obj(filter_object)
    where = body.get("Where")
    if not isinstance(where, list) or not where:
        return None
    aliases: dict[str, str] = {}
    sources = body.get("From")
    for source in sources if isinstance(sources, list) else []:
        entry = _obj(source)
        if "Entity" not in entry:
            raise UnsupportedFilter("filter over a subquery")
        aliases[str(entry.get("Name"))] = str(entry.get("Entity"))
    conditions = [_condition(_obj(item).get("Condition"), aliases) for item in where]
    if len(conditions) == 1:
        return conditions[0]
    joined: list[str | Column | Predicate] = []
    for index, condition in enumerate(conditions):
        joined += [" AND ", condition] if index else [condition]
    return _join(*joined)
