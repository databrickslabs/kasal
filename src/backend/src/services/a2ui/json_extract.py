"""Tolerant JSON extraction from a composer model's reply.

A model wraps its surface in prose or ``` fences, closes the wrong bracket,
or is cut off mid-object. These helpers find the first ``{...}`` block and
repair what can be repaired, and explain the parser's error in words a
correction prompt can use.

Stdlib only: this module is vendored verbatim into every exported Databricks
App next to ``compose.py``, so it must not import anything from ``src``.
"""

from __future__ import annotations

import contextlib
import json
from typing import List, Optional

_FENCE = "```"


def _closer_for(opener: str) -> str:
    return "}" if opener == "{" else "]"


def _close_to(ch: str, stack: List[str], out: List[str]) -> None:
    """Pop open brackets until ``ch`` matches the top, emitting each closer.

    A closer with no matching opener anywhere on the stack is dropped by the
    caller; here it is only consumed when the stack holds its opener.
    """
    while stack and ch != _closer_for(stack[-1]):
        out.append(_closer_for(stack.pop()))
    if stack:
        out.append(ch)
        stack.pop()


def _string_end(s: str, i: int) -> Optional[int]:
    """Index just past the string literal opened by the quote at ``i``, or None
    when the literal is never closed (a truncated reply)."""
    j = i + 1
    while j < len(s):
        ch = s[j]
        if ch == "\\":
            j += 2  # the escaped character, whatever it is, is text
        elif ch == '"':
            return j + 1
        else:
            j += 1
    return None


def _repair_brackets(s: str) -> str:
    """Close what the model left open, in the right order.

    A composer reply for a deeply nested surface (a mind map's children of
    children) sometimes closes an OBJECT while an ARRAY is still open — ``}``
    where ``]`` belonged — and a truncated reply stops mid-structure. Both
    make ``json.loads`` fail one character from the end of an otherwise
    complete surface. This walks the text string-aware, inserts the closer a
    mismatched bracket implies, drops stray closers, and closes whatever is
    still open at the end.
    """
    out: List[str] = []
    stack: List[str] = []
    i = 0
    while i < len(s):
        ch = s[i]
        if ch == '"':  # string literals are copied through untouched
            end = _string_end(s, i)
            if end is None:  # unterminated: close the string, then the brackets
                out.append(s[i:] + '"')
                break
            out.append(s[i:end])
            i = end
            continue
        i += 1
        if ch in "{[":
            stack.append(ch)
            out.append(ch)
        elif ch in "}]":
            if stack:  # a stray closer with nothing open is dropped
                _close_to(ch, stack, out)
        else:
            out.append(ch)
    while stack:
        out.append(_closer_for(stack.pop()))
    return "".join(out)


def _strip_fence(raw: str) -> str:
    """``` ```json\\n{...}\\n``` ```  ->  ``{...}``."""
    s = raw.strip()
    if s.startswith(_FENCE):
        s = s.split(_FENCE, 2)[1] if s.count(_FENCE) >= 2 else s.strip("`")
        if s.lower().startswith("json"):
            s = s[4:]
    return s


def _object_end(s: str, start: int) -> Optional[int]:
    """Index just past the object opened at ``start``, or None if unbalanced."""
    depth = 0
    in_str = False
    escaped = False
    for i in range(start, len(s)):
        ch = s[i]
        if in_str:  # braces inside a string value are text, not structure
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    return None


def _candidate_json(raw: str) -> Optional[str]:
    """The first {...} block of a reply (fences stripped), balanced or not."""
    if not raw:
        return None
    s = _strip_fence(raw)
    start = s.find("{")
    if start == -1:
        return None
    end = _object_end(s, start)
    if end is None:  # unbalanced: the reply was cut off
        return s[start:]
    return s[start:end]


def json_error_of(raw: str) -> str:
    """Why a reply is not JSON, in the parser's words with context — for the
    correction prompt. A model fixes "Expecting ',' at char 1482 near …" far
    more reliably than "that was not valid"."""
    cand = _candidate_json(raw)
    if not cand:
        return "no JSON object found"
    try:
        json.loads(cand)
        return "the JSON parsed but did not describe a valid surface"
    except json.JSONDecodeError as e:
        near = cand[max(0, e.pos - 40) : e.pos + 20].replace("\n", " ")
        return f"{e.msg} at char {e.pos} near: …{near}…"
    except Exception as e:  # noqa: BLE001
        return str(e)[:160]


def extract_json(raw: str) -> Optional[dict[str, object]]:
    """Tolerant parse: strip ``` fences, take the first balanced {...} block,
    and repair mismatched or missing closing brackets before giving up."""
    cand = _candidate_json(raw)
    if not cand:
        return None
    for text in (cand, _repair_brackets(cand)):
        with contextlib.suppress(Exception):  # an unparseable candidate: try the next
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return parsed
    return None
