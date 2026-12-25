"""Read-only checks that survive a network that drops for a while.

``check`` mode runs one ``SELECT COUNT(*)`` per measure. A network that drops mid-run used to
turn every remaining statement into an exception or a failed measure, and a session that could
not be opened turned the whole answer into one error the benchmark could not read. Two rules:

* a statement whose failure is transient is sent again (a read-only count can run twice):
  a broken or timed-out connection, HTTP 429 (too many requests) and 5xx (500, 502, 503, 504).
  Anything else is an answer and is not repeated: a 401 or a 403 (a sign-in or an IP access
  list that refuses the caller: repeating changes nothing), a 400, a SQL error;
* when it still fails, the measure is "not checked", not "failing", and the answer names the
  views that were not checked, with the reason.

Pure apart from the sleep between attempts (injectable for tests).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping

import requests

logger = logging.getLogger(__name__)

ATTEMPTS = 4
#: HTTP statuses worth repeating: too many requests, and the server's own failures.
TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
NOT_CHECKED = "not_checked"

SqlRunner = Callable[[str], Mapping[str, object]]


class TransientFailure(Exception):
    """A statement that still failed transiently after every attempt."""


def transient_reason(outcome: Mapping[str, object]) -> str | None:
    """Why a failed outcome is transient, None when it is an answer (or a success)."""
    if outcome.get("success"):
        return None
    status = outcome.get("http_status")
    if isinstance(status, int) and status in TRANSIENT_STATUSES:
        return f"HTTP {status}"
    return None


#: A connection that broke or timed out (a read-only count can be sent again).
_TRANSIENT_EXCEPTIONS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
)


def retrying(
    run_sql: SqlRunner,
    attempts: int = ATTEMPTS,
    sleep: Callable[[float], None] | None = None,
) -> SqlRunner:
    """``run_sql`` that repeats a statement while it fails transiently (backoff 1, 2, 4 s).

    After the last attempt a transient failure raises :class:`TransientFailure`; any other
    outcome (success or a real error) is returned as it is."""

    def run(sql: str) -> Mapping[str, object]:
        last = ""
        for attempt in range(max(1, attempts)):
            if attempt:
                (sleep or time.sleep)(float(2 ** (attempt - 1)))
            try:
                outcome = run_sql(sql)
            except _TRANSIENT_EXCEPTIONS as exc:
                last = type(exc).__name__
            else:
                reason = transient_reason(outcome)
                if reason is None:
                    return outcome
                last = reason
            logger.warning(
                "[MVDeployer] check statement failed transiently (%s), attempt %d of %d",
                last,
                attempt + 1,
                attempts,
            )
        raise TransientFailure(f"{last} after {attempts} attempts")

    return run


#: What the text of a sign-in that failed on the network says (``requests`` / ``urllib3``).
_NETWORK_MARKERS = (
    "max retries exceeded",
    "connection reset",
    "connection refused",
    "connection aborted",
    "timed out",
    "name resolution",
    "nameresolutionerror",
    "temporarily unavailable",
    "connectionerror",
)


def session_error_is_transient(message: str | None) -> bool:
    """Whether a session that could not be opened failed on the network (worth another try),
    not on the sign-in or the configuration (an untrusted host, no workspace URL)."""
    text = (message or "").lower()
    return text.startswith("authentication error") and any(
        marker in text for marker in _NETWORK_MARKERS
    )


def open_with_retries(
    open_session: Callable[[], tuple[SqlRunner | None, str | None]],
    attempts: int = ATTEMPTS,
    sleep: Callable[[float], None] | None = None,
) -> tuple[SqlRunner | None, str | None, bool]:
    """``(runner, error, transient)``: the session opened again while it fails on the network.
    ``transient`` is true when it still failed on the network after every attempt."""
    runner, error = None, None
    for attempt in range(max(1, attempts)):
        if attempt:
            (sleep or time.sleep)(float(2 ** (attempt - 1)))
        runner, error = open_session()
        if runner is not None or not session_error_is_transient(error):
            return runner, error, False
    return runner, error, True


def http_failure(response: requests.Response) -> dict[str, object]:
    """The outcome of a SQL Statement API request answered with an HTTP error status."""
    return {
        "success": False,
        "http_status": response.status_code,
        "error": response.text[:500],
    }


def not_checked_views(results: Mapping[str, Mapping[str, object]]) -> list[str]:
    """The view names of the results with at least one measure that was not checked."""
    names: list[str] = []
    names.extend(
        str(result.get("view_name") or "")
        for result in results.values()
        if result.get("status") == NOT_CHECKED or result.get(NOT_CHECKED)
    )
    return sorted(n for n in names if n)


def unchecked_answer(
    view_names: Iterable[tuple[str, str]], reason: str
) -> dict[str, dict[str, object]]:
    """Per-view results when no statement could be sent at all (no session)."""
    return {
        key: {"status": NOT_CHECKED, "view_name": name, "message": reason}
        for key, name in view_names
    }


def warning_text(names: list[str], total: int) -> str:
    """The answer's ``warnings`` line for views that were not (fully) checked."""
    shown = ", ".join(names[:5]) + (
        f" and {len(names) - 5} more" if len(names) > 5 else ""
    )
    return (
        f"check: {len(names)} of {total} view(s) not checked completely ({shown}): the "
        "connection failed after retries; their measures are 'not_checked', not failing"
    )
