"""The value of an expression in TMDL text, as TMDL defines it: the one place Kasal reads one.

TMDL (learn.microsoft.com, "Tabular Model Definition Language (TMDL)", section Expressions)
writes an expression after ``=``:

* on the declaration line: ``measure Total = SUM(t[v])``, ``expression P = 1 meta [...]``;
* on the lines after it, one level deeper than the object's properties. The outer
  indentation is not part of the expression, and trailing blank lines are dropped;
* between three backticks: the delimiter right after ``=`` on the declaration line, the
  expression verbatim on the lines after it, and the closing delimiter alone on its line. Its
  indentation is the expression's left boundary; relative indentation is kept. The serializer
  writes this form whenever a plain one would not round-trip (a trailing space, a blank line
  with spaces), so a Fabric ``getDefinition`` carries it for ordinary Power Query.

Kasal's readers used to keep the delimiters and the indentation in the text, so a shared
Power Query read from Fabric TMDL began with three backticks and no M reader accepted it
("the M is not one let block"). Every TMDL reader goes through ``read_expression``.

Pure functions: no I/O.
"""

from __future__ import annotations

import re

FENCE = "```"
_TAB = 4
_SHARED_EXPRESSION = re.compile(
    r"^([ \t]*)expression\s+('(?:[^']|'')+'|[^\s=']+)\s*=[ \t]*(.*)$"
)


def indent_width(line: str) -> int:
    """The width of the line's leading whitespace, a tab counting as ``_TAB`` columns."""
    lead = line[: len(line) - len(line.lstrip(" \t"))]
    return len(lead.expandtabs(_TAB))


def _drop_margin(line: str, width: int) -> str:
    """The line without up to ``width`` columns of leading whitespace."""
    col = 0
    i = 0
    while i < len(line) and line[i] in " \t" and col < width:
        col = (col // _TAB + 1) * _TAB if line[i] == "\t" else col + 1
        i += 1
    return line[i:]


def _fenced(lines: list[str], start: int, rest: str) -> tuple[str, int]:
    body = [rest] if rest.strip() else []
    j = start
    while j < len(lines) and lines[j].strip() != FENCE:
        body.append(lines[j])
        j += 1
    if j < len(lines):
        margin = indent_width(lines[j])
        nxt = j + 1
    else:  # no closing delimiter: the text ends the expression
        filled = [indent_width(ln) for ln in body if ln.strip()]
        margin = min(filled) if filled else 0
        nxt = j
    return "\n".join(_drop_margin(ln, margin) for ln in body), nxt


def read_expression(
    lines: list[str], start: int, after_equals: str, declaration_indent: int
) -> tuple[str, int]:
    """The expression a declaration ends with, and the index of the first line after it.

    ``after_equals``: the declaration line's text after ``=``. ``lines[start:]``: the lines
    after the declaration. ``declaration_indent``: the declaration line's ``indent_width``;
    a line indented no deeper ends a multi-line expression.
    """
    head = after_equals.strip()
    if head.startswith(FENCE):
        return _fenced(lines, start, head[len(FENCE) :])
    if head:
        return head, start
    body: list[str] = []
    level: int | None = None
    j = start
    while j < len(lines):
        line = lines[j].rstrip("\r")
        if not line.strip():
            body.append("")
            j += 1
            continue
        width = indent_width(line)
        if width <= declaration_indent or (level is not None and width < level):
            break
        if level is None:
            if line.strip() == FENCE:  # ``=`` then the delimiter on the next line
                return _fenced(lines, j + 1, "")
            level = width
        body.append(line)
        j += 1
    while body and not body[-1].strip():
        body.pop()
    if level is None:
        return "", j
    return "\n".join(_drop_margin(ln, level) for ln in body), j


def unquote_name(name: str) -> str:
    """``'Sales Region'`` -> ``Sales Region`` (``''`` inside is one quote); a bare name as is."""
    name = name.strip()
    if len(name) > 1 and name.startswith("'") and name.endswith("'"):
        return name[1:-1].replace("''", "'")
    return name


def shared_expressions(content: str) -> dict[str, str]:
    """``{name: M}`` of every ``expression`` (shared query or parameter) in an
    ``expressions.tmdl`` text; the properties after an expression are not part of it."""
    lines = content.replace("\r\n", "\n").split("\n")
    found: dict[str, str] = {}
    i = 0
    while i < len(lines):
        match = _SHARED_EXPRESSION.match(lines[i])
        i += 1
        if not match:
            continue
        value, i = read_expression(
            lines, i, match.group(3), indent_width(match.group(1))
        )
        found[unquote_name(match.group(2))] = value.strip()
    return found
