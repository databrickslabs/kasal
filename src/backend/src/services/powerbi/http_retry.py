"""Retry shared by every Power BI and Fabric REST call: throttling (HTTP 429) and transient failures.

One policy for all call sites (executeQueries, getDefinition and its operation polls, report and refresh
listings, admin scanner calls):

- **Throttled (429)**: wait as the service asks, else back off exponentially, and give up after a bounded
  number of attempts or total wait.
- **Transient failure**: a timeout, a dropped or refused connection, or HTTP 502 / 503 / 504 is tried again
  after a short exponential wait, ``MAX_TRANSIENT_ATTEMPTS`` calls in all. Any other error (400, 401, 403,
  404, 500, a programming error) is not retried: repeating it would give the same answer.

When the attempts are spent the last response is returned unchanged, or the last exception is raised
unchanged, so the caller reports what the service said.

The helpers take any response with ``status_code``, ``headers`` and ``text`` (``requests`` and ``httpx``
responses both qualify), and never log the URL, headers or bodies: only the label, the attempt and the wait.

Stdlib only. ``pipeline_config.py`` also loads this file by path (the standalone CLI), so it must not import
its siblings.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Protocol, TypeVar

logger = logging.getLogger(__name__)

THROTTLED = 429
#: Calls made per logical request: the first call plus up to four retries.
MAX_ATTEMPTS = 5
#: Longest single wait, whatever the service asks for.
MAX_WAIT_PER_RETRY_S = 120.0
#: Waiting budget per logical request; a retry that would exceed it is not made.
MAX_TOTAL_WAIT_S = 240.0
_BACKOFF_BASE_S = 2.0
#: Added to a service-given wait so the retry does not land on the boundary.
_HINT_MARGIN_S = 1.0
#: Gateway answers that say "try again", not "your request is wrong".
TRANSIENT_STATUSES = frozenset({502, 503, 504})
#: Calls made per logical request when it fails transiently: the first call plus two retries.
MAX_TRANSIENT_ATTEMPTS = 3
_TRANSIENT_BACKOFF_BASE_S = 2.0
# Exception class names (``requests``, ``urllib3``, ``httpx``, ``httpcore``) that mean the request may
# succeed when sent again. Matched by name over the MRO: this file must not import either library.
_TRANSIENT_ERROR_NAMES = frozenset(
    {
        "Timeout",  # requests: ConnectTimeout, ReadTimeout
        "ConnectionError",  # requests: refused, reset, DNS
        "ChunkedEncodingError",  # requests: the connection dropped mid-answer
        "TimeoutException",  # httpx: Connect/Read/Write/PoolTimeout
        "NetworkError",  # httpx: ConnectError, ReadError, WriteError, CloseError
        "RemoteProtocolError",  # httpx: the server closed the connection
        "ProtocolError",  # urllib3 / httpcore
    }
)
_HTTP_LIBRARIES = ("requests", "urllib3", "httpx", "httpcore")
_RETRY_IN = re.compile(r"Retry in (\d{1,4}) seconds", re.IGNORECASE)
_BODY_SCAN_CHARS = 500


class ThrottledResponse(Protocol):
    """The three attributes the retry policy reads; requests and httpx responses both satisfy it."""

    @property
    def status_code(self) -> int: ...

    @property
    def headers(self) -> Mapping[str, str]: ...

    @property
    def text(self) -> str: ...


R = TypeVar("R", bound=ThrottledResponse)


def retry_after_seconds(response: ThrottledResponse) -> float | None:
    """Seconds the service asked us to wait: the ``Retry-After`` header (seconds or HTTP date), else the
    ``Retry in N seconds`` text of the message. None when it said nothing usable."""
    header = str(response.headers.get("Retry-After", "")).strip()
    if header.isdigit():
        return float(header)
    if header:
        try:
            when = parsedate_to_datetime(header)
        except (TypeError, ValueError):
            when = None
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    match = _RETRY_IN.search(response.text[:_BODY_SCAN_CHARS])
    return float(match.group(1)) if match else None


def is_transient_error(error: BaseException) -> bool:
    """True for a timeout or a connection failure: the same request may succeed when sent again."""
    if isinstance(error, (TimeoutError, ConnectionError)):
        return True
    return any(
        cls.__name__ in _TRANSIENT_ERROR_NAMES
        and cls.__module__.split(".")[0] in _HTTP_LIBRARIES
        for cls in type(error).__mro__
    )


class ThrottleBudget:
    """The attempts and the waiting left for one logical request.

    ``wait_before_retry`` takes the response just received and returns the seconds to sleep before the next
    attempt, or None when the response is neither throttled nor a transient failure, or the budget is spent
    (the caller then returns it). ``wait_after_error`` does the same for an exception the call raised (the
    caller then raises it). Throttling and transient failures are counted apart: a request can wait out a
    429 and still have its retries for a timeout.
    """

    def __init__(self, label: str) -> None:
        self._label = label
        self._attempt = 1
        self._waited = 0.0
        self._transient_attempt = 1

    def _wait_for_transient(self, what: str) -> float | None:
        if self._transient_attempt >= MAX_TRANSIENT_ATTEMPTS:
            logger.warning(
                "%s: %s on attempt %d of %d; giving up",
                self._label,
                what,
                self._transient_attempt,
                MAX_TRANSIENT_ATTEMPTS,
            )
            return None
        seconds = _TRANSIENT_BACKOFF_BASE_S * float(1 << (self._transient_attempt - 1))
        self._transient_attempt += 1
        logger.warning(
            "%s: %s; retry %d of %d in %.0fs",
            self._label,
            what,
            self._transient_attempt - 1,
            MAX_TRANSIENT_ATTEMPTS - 1,
            seconds,
        )
        return seconds

    def wait_after_error(self, error: BaseException) -> float | None:
        """Seconds to wait before sending again after ``error``; None when it is not transient or the
        attempts are spent. Only the exception's class is logged: its text can quote the request.
        """
        if not is_transient_error(error):
            return None
        return self._wait_for_transient(type(error).__name__)

    def wait_before_retry(self, response: ThrottledResponse) -> float | None:
        if response.status_code in TRANSIENT_STATUSES:
            return self._wait_for_transient(f"HTTP {response.status_code}")
        if response.status_code != THROTTLED or self._attempt >= MAX_ATTEMPTS:
            return None
        hint = retry_after_seconds(response)
        if hint is None:
            seconds = min(
                MAX_WAIT_PER_RETRY_S, _BACKOFF_BASE_S * float(1 << (self._attempt - 1))
            )
        else:
            seconds = min(MAX_WAIT_PER_RETRY_S, hint + _HINT_MARGIN_S)
        if self._waited + seconds > MAX_TOTAL_WAIT_S:
            logger.info(
                "%s: throttled (HTTP 429) and the waiting budget is spent; not retrying",
                self._label,
            )
            return None
        self._attempt += 1
        self._waited += seconds
        logger.info(
            "%s: throttled (HTTP 429); retry %d of %d in %.0fs",
            self._label,
            self._attempt - 1,
            MAX_ATTEMPTS - 1,
            seconds,
        )
        return seconds


def send_with_throttle_retry(send: Callable[[], R], label: str) -> R:
    """Call ``send`` until it is neither throttled nor failing transiently, within the budget.

    Synchronous (``time.sleep``): for the tools' own threads, never for a coroutine.
    """
    budget = ThrottleBudget(label)
    while True:
        try:
            response = send()
        except Exception as error:
            seconds = budget.wait_after_error(error)
            if seconds is None:
                raise
        else:
            seconds = budget.wait_before_retry(response)
            if seconds is None:
                return response
        time.sleep(seconds)


async def send_with_throttle_retry_async(
    send: Callable[[], Awaitable[R]], label: str
) -> R:
    """Asynchronous twin of :func:`send_with_throttle_retry` (``asyncio.sleep``, never blocks the loop)."""
    budget = ThrottleBudget(label)
    while True:
        try:
            response = await send()
        except Exception as error:
            seconds = budget.wait_after_error(error)
            if seconds is None:
                raise
        else:
            seconds = budget.wait_before_retry(response)
            if seconds is None:
                return response
        await asyncio.sleep(seconds)
