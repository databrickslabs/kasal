"""The columns a source-layer view will have, read from the DDL the generator emits for it.

In read mode (``read_from_source_layer``) every metric view reads the source-layer views, and its
references must name their columns. The reconciliation loop deploys the views and reads their
real columns (``source_columns_json``); without the loop nothing has been deployed, and the
generator used to name columns from the Power BI model instead (``month_name`` for the view's
``MonthName``, a calculated column the view leaves as a TODO), so the metric views failed on
deploy with UNRESOLVED_COLUMN.

The generator writes the views' DDL itself, so most of their columns are known before anything
is deployed: this module reads them off the DDL. It follows the view's final SELECT through
``*`` / ``* EXCEPT (...)`` into a subquery, a CTE or embedded ``VALUES ... AS t(cols)``. A ``*``
over a physical table resolves when the pipeline config lists that table's columns
(``source_table_columns``: ``{"catalog.schema.table": [columns]}``, see ``physical_columns``).
When it does not, or an item has no name it can be sure of, the view's columns are unknown
(``None``), and nothing is checked against them: a guess would drop what is there.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Optional

_HEADER_END = re.compile(r"\nAS\n")
_IDENT = r"(?:`(?:[^`]|``)+`|[A-Za-z_]\w*)"
_SET_OP = re.compile(r"\bUNION\b", re.IGNORECASE)
_SELECT_HEAD = re.compile(r"^\s*SELECT\s+(?:(?:DISTINCT|ALL)\s+)?", re.IGNORECASE)
_FROM = re.compile(r"\bFROM\b", re.IGNORECASE)
_CLAUSE_END = re.compile(
    r"\b(?:WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|QUALIFY|WINDOW|LATERAL\s+VIEW|"
    r"CLUSTER\s+BY|DISTRIBUTE\s+BY|SORT\s+BY|PIVOT|UNPIVOT|TABLESAMPLE)\b",
    re.IGNORECASE,
)
_EXCEPT = re.compile(r"^\*\s*EXCEPT\s*\((?P<cols>.*)\)$", re.IGNORECASE | re.DOTALL)
_QUALIFIED_STAR = re.compile(
    rf"^{_IDENT}\s*\.\s*\*(?:\s*EXCEPT\s*\((?P<cols>.*)\))?$", re.IGNORECASE | re.DOTALL
)
_EXPLICIT_ALIAS = re.compile(rf"\bAS\s+(?P<name>{_IDENT})\s*$", re.IGNORECASE)
_PLAIN_COLUMN = re.compile(rf"^(?:{_IDENT}\s*\.\s*)*(?P<name>{_IDENT})$")
_IMPLICIT_ALIAS = re.compile(rf"[\w)`'\"]\s+(?P<name>{_IDENT})\s*$")
_VALUES_ALIAS = re.compile(
    rf"\bAS\s+{_IDENT}\s*\((?P<cols>[^()]*)\)\s*$|\s{_IDENT}\s*\((?P<bare>[^()]*)\)\s*$",
    re.IGNORECASE,
)
_CTE = re.compile(rf"\s*(?P<name>{_IDENT})\s*(?:\([^()]*\)\s*)?AS\s*\(", re.IGNORECASE)
_TABLE_REF = re.compile(
    rf"^(?P<name>{_IDENT}(?:\s*\.\s*{_IDENT})*)(?:\s+(?:AS\s+)?{_IDENT})?$",
    re.IGNORECASE,
)
# Words that end an expression; never an implicit alias.
_NOT_ALIAS = frozenset(
    {"end", "null", "true", "false", "and", "or", "not", "is", "in", "then", "else"}
)


def _unquote(name: str) -> str:
    name = name.strip()
    if name.startswith("`") and name.endswith("`") and len(name) >= 2:
        return name[1:-1].replace("``", "`")
    return name


def _mask(sql: str) -> str:
    """``sql`` of the same length with quoted text and comments blanked, and everything inside
    parentheses blanked except the parentheses themselves: what is left is the top level. A
    back-quoted name at the top level stays one identifier (```x...x```), so it can be matched
    as a name and sliced out of ``sql`` at the same positions."""
    out: list[str] = []
    depth, quote, i, n = 0, "", 0, len(sql)
    while i < n:
        ch = sql[i]
        if quote:
            keep = depth == 0 and quote == "`"
            if ch == quote:
                if i + 1 < n and sql[i + 1] == quote:
                    out.append("xx" if keep else "  ")
                    i += 2
                    continue
                quote = ""
                out.append("`" if keep else " ")
            else:
                out.append("x" if keep else " ")
            i += 1
            continue
        if ch in "'\"`":
            quote = ch
            out.append(ch if depth == 0 and ch == "`" else " ")
            i += 1
            continue
        if sql.startswith("--", i):
            end = sql.find("\n", i)
            end = n if end < 0 else end
            out.append(" " * (end - i))
            i = end
            continue
        if sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            end = n if end < 0 else end + 2
            out.append(" " * (end - i))
            i = end
            continue
        if ch == "(":
            out.append("(" if depth == 0 else " ")
            depth += 1
        elif ch == ")":
            depth -= 1
            out.append(")" if depth == 0 else " ")
        else:
            out.append(ch if depth == 0 else " ")
        i += 1
    return "".join(out)


def _strip_comments(sql: str) -> str:
    """``sql`` without ``--`` and ``/* */`` comments (quoted text kept)."""
    out: list[str] = []
    quote, i, n = "", 0, len(sql)
    while i < n:
        ch = sql[i]
        if quote:
            out.append(ch)
            if ch == quote:
                quote = ""
            i += 1
            continue
        if ch in "'\"`":
            quote = ch
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            i = n if end < 0 else end
            continue
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end < 0 else end + 2
            out.append(" ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _without_outer_parens(sql: str) -> str:
    text = sql.strip().rstrip(";").strip()
    while text.startswith("(") and text.endswith(")"):
        mask = _mask(text)
        if mask.find(")") != len(text) - 1:
            break
        text = text[1:-1].strip()
    return text


def _split_top(text: str, mask: str, separator: str = ",") -> list[str]:
    parts, start = [], 0
    for i, ch in enumerate(mask):
        if ch == separator:
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return parts


def _column_list(text: str) -> list[str] | None:
    names = [_unquote(p) for p in _split_top(text, _mask(text)) if p.strip()]
    return names if all(re.fullmatch(r".+", n) for n in names) else None


def _without(columns: list[str], excepted: str) -> list[str] | None:
    removed = _column_list(excepted)
    if removed is None:
        return None
    gone = {_unquote(c).lower() for c in removed}
    return [c for c in columns if c.lower() not in gone]


def _ctes(sql: str, mask: str, ctes: dict[str, str]) -> tuple[str, dict[str, str]]:
    """The statement after a leading ``WITH`` block, and the CTEs it defines."""
    head = re.match(r"^\s*WITH\s+(?:RECURSIVE\s+)?", mask, re.IGNORECASE)
    if not head:
        return sql, ctes
    found = dict(ctes)
    pos = head.end()
    while True:
        match = _CTE.match(sql, pos)
        if not match:
            return sql[pos:], found
        open_at = match.end() - 1
        close = mask.find(")", open_at)
        if close < 0:
            return sql[pos:], found
        found[_unquote(match.group("name")).lower()] = sql[open_at + 1 : close]
        rest = re.match(r"\s*,", mask[close + 1 :])
        if not rest:
            return sql[close + 1 :], found
        pos = close + 1 + rest.end()


_JOIN_SPLIT = re.compile(
    r",|\b(?:(?:NATURAL\s+)?(?:LEFT|RIGHT|FULL|INNER|CROSS|SEMI|ANTI)\s+)*(?:OUTER\s+)?JOIN\b",
    re.IGNORECASE,
)
_JOIN_CONDITION = re.compile(r"\b(?:ON|USING)\b", re.IGNORECASE)
_SOURCE_ALIAS = re.compile(rf"(?:\bAS\s+|\s)(?P<alias>{_IDENT})\s*$", re.IGNORECASE)

#: A FROM item: its alias (lower case, "" for none) and its columns (None when unknown).
Source = tuple[str, Optional[list[str]]]
#: Columns of physical tables, by lower-cased dotted name without back-quotes.
Physical = Mapping[str, list[str]]


def _plain_name(name: str) -> str:
    parts = re.split(r"\s*\.\s*", name.strip())
    return ".".join(_unquote(p).lower() for p in parts if p.strip())


def _physical_lookup(name: str, physical: Physical | None) -> list[str] | None:
    """The listed columns of a physical table: its full name, or the one listed name it is
    the dotted tail of (``schema.table`` for ``catalog.schema.table``), or the reverse.
    """
    if not physical:
        return None
    want = _plain_name(name)
    listed_columns = {_plain_name(k): v for k, v in physical.items()}
    if want in listed_columns:
        return list(listed_columns[want])
    hits = [
        cols
        for listed, cols in listed_columns.items()
        if listed.endswith("." + want) or want.endswith("." + listed)
    ]
    return list(hits[0]) if len(hits) == 1 else None


def physical_columns(config: Mapping[str, object] | None) -> dict[str, list[str]]:
    """``source_table_columns`` of the pipeline config: ``{table: [columns]}`` of physical
    tables a source view reads with ``*``. Names are matched without case or back-quotes; a
    malformed entry is ignored."""
    raw = (config or {}).get("source_table_columns")
    out: dict[str, list[str]] = {}
    if not isinstance(raw, Mapping):
        return out
    for table, columns in raw.items():
        if (
            isinstance(columns, list)
            and columns
            and all(isinstance(c, str) and c.strip() for c in columns)
        ):
            out[_plain_name(str(table))] = [c.strip() for c in columns]
    return out


def _one_source(
    text: str, ctes: dict[str, str], depth: int, physical: Physical | None = None
) -> Source:
    """One FROM item (a table, a CTE, a subquery or VALUES) with its alias and columns."""
    text = text.strip()
    mask = _mask(text)
    if re.match(r"(?i)VALUES\b", text):
        values = _VALUES_ALIAS.search(text)
        if values is None:
            return "", None
        return "", _column_list(values.group("cols") or values.group("bare") or "")
    if text.startswith("("):
        close = mask.find(")")
        rest = text[close + 1 :]
        named = _SOURCE_ALIAS.search(" " + rest)
        alias = _unquote(named.group("alias")).lower() if named else ""
        return alias, output_columns(text[1:close], ctes, depth + 1, physical)
    ref = _TABLE_REF.match(text)
    if ref is None:
        return "", None
    name = ref.group("name")
    leaf = _unquote(re.split(r"\s*\.\s*", name)[-1]).lower()
    after = text[ref.end("name") :]
    named = _SOURCE_ALIAS.search(" " + after) if after.strip() else None
    alias = _unquote(named.group("alias")).lower() if named else leaf
    if "." not in _mask(name) and leaf in ctes:
        inner = {k: v for k, v in ctes.items() if k != leaf}
        return alias, output_columns(ctes[leaf], inner, depth + 1, physical)
    # A physical table: its columns are not in the DDL, only in the config when listed.
    return alias, _physical_lookup(name, physical)


def _sources(
    from_text: str, ctes: dict[str, str], depth: int, physical: Physical | None = None
) -> list[Source]:
    """The FROM items of a FROM clause, joined ones included, with their columns."""
    text = from_text.strip()
    if re.match(r"(?i)VALUES\b", text):
        return [_one_source(text, ctes, depth, physical)]
    mask = _mask(text)
    out: list[Source] = []
    start = 0
    for match in [*_JOIN_SPLIT.finditer(mask), None]:
        stop = match.start() if match else len(text)
        piece, piece_mask = text[start:stop], mask[start:stop]
        condition = _JOIN_CONDITION.search(piece_mask)
        if condition:
            piece = piece[: condition.start()]
        if piece.strip():
            out.append(_one_source(piece, ctes, depth, physical))
        if match:
            start = match.end()
    return out


def _item_names(item: str, sources: list[Source]) -> list[str] | None:
    """The output column(s) of one select item; None when they cannot be known."""
    text = item.strip()
    mask = _mask(text)
    single = sources[0][1] if len(sources) == 1 else None
    if text == "*":
        return single
    excepted = _EXCEPT.match(text)
    if excepted:
        return None if single is None else _without(single, excepted.group("cols"))
    qualified = _QUALIFIED_STAR.match(text)
    if qualified:
        owner = _unquote(re.split(r"\s*\.\s*\*", text)[0].split(".")[-1]).lower()
        found = [cols for alias, cols in sources if alias == owner]
        if len(found) != 1 or found[0] is None:
            return None
        cols = qualified.group("cols")
        return found[0] if cols is None else _without(found[0], cols)
    alias = _EXPLICIT_ALIAS.search(mask)
    if alias:
        return [_unquote(text[alias.start("name") : alias.end("name")])]
    plain = _PLAIN_COLUMN.match(text)
    if plain:
        return [_unquote(plain.group("name"))]
    implicit = _IMPLICIT_ALIAS.search(mask)
    if implicit:
        name = _unquote(text[implicit.start("name") : implicit.end("name")])
        if name.lower() not in _NOT_ALIAS:
            return [name]
    return None


def output_columns(
    sql: str,
    ctes: Mapping[str, str] | None = None,
    depth: int = 0,
    physical: Physical | None = None,
) -> list[str] | None:
    """The output columns of a query, in order and as spelled; None when not fully known."""
    if depth > 25:
        return None
    text = _without_outer_parens(_strip_comments(sql or ""))
    body, defined = _ctes(text, _mask(text), dict(ctes or {}))
    body = _without_outer_parens(body)
    mask = _mask(body)
    union = _SET_OP.search(mask)
    if union:  # a set operation is named by its first branch
        return output_columns(body[: union.start()], defined, depth + 1, physical)
    if body.startswith("(") or re.match(r"(?i)WITH\b", body):
        if body == text:
            return None
        return output_columns(body, defined, depth + 1, physical)
    head = _SELECT_HEAD.match(mask)
    if not head:
        return None
    from_at = _FROM.search(mask, head.end())
    select_end = from_at.start() if from_at else len(body)
    sources: list[Source] = []
    if from_at:
        end = _CLAUSE_END.search(mask, from_at.end())
        from_text = body[from_at.end() : end.start() if end else len(body)]
        sources = _sources(from_text, defined, depth, physical)
    items = body[head.end() : select_end]
    names: list[str] = []
    for item in _split_top(items, mask[head.end() : select_end]):
        if not item.strip():
            continue
        found = _item_names(item, sources)
        if found is None:
            return None
        names.extend(found)
    unique: dict[str, str] = {}
    for name in names:
        unique.setdefault(name.lower(), name)
    return list(unique.values())


def view_columns(ddl: str, physical: Physical | None = None) -> list[str] | None:
    """The columns of the view a ``CREATE ... VIEW ... AS <query>`` DDL creates."""
    parts = _HEADER_END.split(ddl or "", maxsplit=1)
    if len(parts) != 2:
        return None
    return output_columns(parts[1], physical=physical)


def declared_source_columns(
    ddl_map: Mapping[str, object], physical: Physical | None = None
) -> dict[str, list[str]]:
    """``{table: columns}`` for every view of the layer that is emitted (DDL, no error): the
    columns its DDL gives it, ``[]`` when they cannot be read off it. A table with no view is
    left out, as the loop leaves out a view it could not create (``source_columns.py``).
    """
    out: dict[str, list[str]] = {}
    for table, raw in (ddl_map or {}).items():
        entry = raw if isinstance(raw, Mapping) else {}
        ddl = str(entry.get("ddl") or "")
        if entry.get("error") or not ddl.strip():
            continue
        out[str(table)] = view_columns(ddl, physical) or []
    return out
