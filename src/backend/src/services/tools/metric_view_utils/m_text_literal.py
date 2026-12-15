"""Power Query M text literals: the one place their escapes are decoded.

The Power Query M language specification ("Lexical structure", text literals) defines, inside
``"..."``:

* ``""`` is one double quote;
* ``#(`` *escape-sequence-list* ``)`` is a character escape. The list is one or more of
  ``cr``, ``lf``, ``tab``, ``#`` (the ``#`` character itself), four hex digits (``#(000D)``)
  or eight hex digits (``#(0001F600)``), separated by commas: ``#(cr,lf)``.

A native query is written in such a literal, so its line breaks arrive as ``#(lf)``. Left as
written they reach the warehouse (``PARSE_SYNTAX_ERROR at or near '#'``). The decoding is one
left-to-right pass, so ``#(#)(lf)`` is the six characters ``#(lf)`` and not a line break.

A sequence the specification does not define (``#(foo)``) is an error in M; here it is left
as written, so nothing is invented. The control-character names are matched in any case,
as the readers this module replaces did.

Pure functions: no I/O.
"""

from __future__ import annotations

import re

_CONTROL = {"cr": "\r", "lf": "\n", "tab": "\t", "#": "#"}
_ONE = r"(?:cr|lf|tab|#|[0-9A-Fa-f]{8}|[0-9A-Fa-f]{4})"
_ESCAPE = rf"#\(({_ONE}(?:,{_ONE})*)\)"
_ESCAPES = re.compile(_ESCAPE, re.IGNORECASE)
_ESCAPES_AND_QUOTES = re.compile(rf'{_ESCAPE}|("")', re.IGNORECASE)


def _characters(sequence_list: str) -> str | None:
    """The characters of one escape-sequence list; None when a code point does not exist."""
    out: list[str] = []
    for item in sequence_list.split(","):
        control = _CONTROL.get(item.lower())
        if control is not None:
            out.append(control)
            continue
        code = int(item, 16)
        if code > 0x10FFFF:
            return None
        out.append(chr(code))
    return "".join(out)


def _replace(match: re.Match[str]) -> str:
    if match.group(1) is None:
        return '"'
    decoded = _characters(match.group(1))
    return match.group(0) if decoded is None else decoded


def decode_m_text(body: str) -> str:
    """The text of an M text literal, given what stands between its outer quotes."""
    if not body or ("#(" not in body and '""' not in body):
        return body
    return _ESCAPES_AND_QUOTES.sub(_replace, body)


def decode_m_escapes(text: str) -> str:
    """``text`` with its ``#(...)`` character escapes decoded and its quotes untouched.

    For SQL that was cut out of an M literal by a reader that did not decode it (a stored
    transpilation, a scan): the doubled quotes of such text are handled by its caller.
    """
    if not text or "#(" not in text:
        return text
    return _ESCAPES.sub(_replace, text)
