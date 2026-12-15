"""A Power BI measure that raises an error must not hide the rest of its view (pure).

The measures of a view are queried together, one ``SUMMARIZECOLUMNS`` per filter
group. When one measure of the model raises a calculation error (an integer
compared with text, a table the model no longer has), Power BI fails the whole
query. The comparison then used to stop for the view with "DAX query failed".

``isolate_errors`` finds the erroring measures by halving: the group is split in
two, each half is queried, a half that still fails is split again, down to one
measure. A measure that fails alone is reported with Power BI's own error text
and left out of the comparison; every other measure is compared as usual. A
group of ``n`` measures with ``k`` erroring ones costs about ``2k·log2(n)``
extra queries, so a healthy view pays nothing and a view with one bad measure a
handful.

Errors that are not about a measure (sign-in, permissions, a model that is not
found, throttling, a server error) are not split: every half would fail the same
way. Timeouts keep going to the retry ladder (``pbi_retry.py``).
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Optional

from .mapping import Measure
from .pbi_retry import BuildFn, Recovery, TimeoutLadder, is_timeout

MAX_ERROR_CHARS = 500
# Sign-in, permission, not found, throttling, server side: not caused by one measure.
_NOT_A_MEASURE_ERROR = re.compile(r"\bHTTP\s+(?:401|403|404|429|5\d\d)\b", re.I)
_MAX_JSON_DEPTH = 8


def is_measure_error(error: object) -> bool:
    """True for an executor error that one measure of the query can have caused."""
    if error is None or not str(error).strip():
        return False
    return not is_timeout(error) and not _NOT_A_MEASURE_ERROR.search(str(error))


def _detail_values(node: object, depth: int, found: list[str]) -> None:
    """The ``detail.value`` texts of a Power BI error body, in order."""
    if depth > _MAX_JSON_DEPTH:
        return
    if isinstance(node, list):
        for item in node:
            _detail_values(item, depth + 1, found)
    elif isinstance(node, dict):
        detail = node.get("detail")
        if isinstance(detail, dict) and isinstance(detail.get("value"), str):
            found.append(detail["value"].strip())
        for value in node.values():
            _detail_values(value, depth + 1, found)


def power_bi_error_text(error: object) -> str:
    """Power BI's own message out of an executor error, shortened.

    The executor reports ``HTTP 400: {json}``; the message a person can act on
    is in the body's ``details[].detail.value``. Without a readable body the
    error is returned as it is (shortened).
    """
    text = " ".join(str(error).split())
    start = text.find("{")
    if start >= 0:
        try:
            body = json.loads(text[start:])
        except ValueError:
            body = None
        found: list[str] = []
        _detail_values(body, 0, found)
        messages = [m for m in dict.fromkeys(found) if m and not m.isdigit()]
        if messages:
            text = " ".join(" | ".join(messages).split())
    return text[:MAX_ERROR_CHARS]


def isolate_errors(
    ladder: TimeoutLadder,
    measures: Sequence[Measure],
    build: BuildFn,
    error: object,
    period: Optional[str] = None,
) -> tuple[Recovery, dict[str, str]]:
    """Split a failed query until the erroring measures are known.

    ``error`` is what the query over all ``measures`` returned. Returns the
    frames of the measures that could be queried (and any that timed out on the
    way), and ``{measure: Power BI's error text}`` for the ones that fail alone.
    """
    out = Recovery()
    errored: dict[str, str] = {}
    pending: list[tuple[list[Measure], object]] = [(list(measures), error)]
    while pending:
        group, group_error = pending.pop(0)
        if len(group) == 1:
            errored[group[0].ucmv_measure] = power_bi_error_text(group_error)
            continue
        middle = len(group) // 2
        for half in (group[:middle], group[middle:]):
            frame, half_error = ladder.attempt(build, half, period)
            if frame is not None:
                out.frames.append(frame)
            elif is_timeout(half_error):
                out.absorb(
                    ladder.recover_period(half, build, period)
                    if period is not None
                    else ladder.recover(half, build, None)
                )
            elif is_measure_error(half_error):
                pending.append((half, half_error))
            elif half_error is not None and str(half_error).strip():
                # Not a measure's doing (throttled, signed out): nothing to split.
                text = power_bi_error_text(half_error)
                errored.update({m.ucmv_measure: text for m in half})
            # else: no rows for this half; its measures are compared as missing.
    return out, errored
