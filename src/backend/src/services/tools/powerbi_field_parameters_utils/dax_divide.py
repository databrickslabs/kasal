"""Rewrite DAX ``DIVIDE(numerator, denominator)`` calls into SQL.

The arguments are split on top-level commas with a bracket-aware scanner, so
arguments that contain their own calls (``DIVIDE(SUM(t[a]), SUM(t[b]))``) keep
their parentheses intact.
"""

import re
from typing import List, Optional, Tuple

_DIVIDE_CALL = re.compile(r"\bDIVIDE\s*\(", re.IGNORECASE)
_OPENERS = "([{"
_CLOSERS = ")]}"


def _split_call_args(sql: str, start: int) -> Optional[Tuple[List[str], int]]:
    """Split the arguments of a call whose ``(`` ends just before ``start``.

    Returns the argument texts and the index just past the closing parenthesis,
    or ``None`` when the call is not closed.
    """
    args: List[str] = []
    depth = 0
    arg_start = start
    for index in range(start, len(sql)):
        char = sql[index]
        if char in _OPENERS:
            depth += 1
        elif char in _CLOSERS:
            if depth == 0:
                if char != ")":
                    return None
                args.append(sql[arg_start:index])
                return args, index + 1
            depth -= 1
        elif char == "," and depth == 0:
            args.append(sql[arg_start:index])
            arg_start = index + 1
    return None


def rewrite_divide_calls(sql: str) -> str:
    """Replace each two-argument ``DIVIDE(a, b)`` with ``(a) / NULLIF(b, 0)``.

    Calls that are unclosed or do not have exactly two arguments are left as is.
    """
    pieces: List[str] = []
    position = 0
    while True:
        match = _DIVIDE_CALL.search(sql, position)
        if match is None:
            break
        parsed = _split_call_args(sql, match.end())
        if parsed is None or len(parsed[0]) != 2:
            pieces.append(sql[position : match.end()])
            position = match.end()
            continue
        args, end = parsed
        pieces.append(sql[position : match.start()])
        pieces.append(f"({args[0].strip()}) / NULLIF({args[1].strip()}, 0)")
        position = end
    pieces.append(sql[position:])
    return "".join(pieces)
