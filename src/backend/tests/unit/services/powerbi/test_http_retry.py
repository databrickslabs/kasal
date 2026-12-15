"""Throttling (HTTP 429) retry: the wait each response asks for, the bounds, and no sleeping in tests."""

import asyncio
from unittest.mock import patch

import pytest

from src.services.powerbi import http_retry


class _Resp:
    def __init__(self, status_code=200, text="", headers=None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}


@pytest.fixture
def sleeps():
    with patch("src.services.powerbi.http_retry.time.sleep") as sleep:
        yield sleep


def test_retry_after_header_in_seconds_wins_over_message():
    resp = _Resp(429, "Retry in 48 seconds.", {"Retry-After": "5"})
    assert http_retry.retry_after_seconds(resp) == 5.0


def test_retry_after_http_date_is_a_wait_from_now():
    resp = _Resp(429, "", {"Retry-After": "Wed, 21 Oct 2099 07:28:00 GMT"})
    assert http_retry.retry_after_seconds(resp) > 0


def test_retry_in_message_is_read_when_there_is_no_header():
    assert (
        http_retry.retry_after_seconds(_Resp(429, '{"message":"Retry in 48 seconds."}'))
        == 48.0
    )


def test_no_hint_gives_none():
    assert http_retry.retry_after_seconds(_Resp(429, "busy")) is None


def test_throttled_calls_wait_as_asked_and_are_retried(sleeps):
    responses = [
        _Resp(429, "Retry in 48 seconds"),
        _Resp(429, "", {"Retry-After": "5"}),
        _Resp(200),
    ]
    result = http_retry.send_with_throttle_retry(lambda: responses.pop(0), "test call")
    assert result.status_code == 200
    assert [c.args[0] for c in sleeps.call_args_list] == [49, 6]


def test_without_a_hint_the_wait_is_exponential(sleeps):
    responses = [_Resp(429) for _ in range(4)] + [_Resp(200)]
    http_retry.send_with_throttle_retry(lambda: responses.pop(0), "test call")
    assert [c.args[0] for c in sleeps.call_args_list] == [2, 4, 8, 16]


def test_attempts_are_bounded_and_the_last_response_is_returned(sleeps):
    calls = []

    def send():
        calls.append(1)
        return _Resp(429, "busy")

    result = http_retry.send_with_throttle_retry(send, "test call")
    assert result.status_code == 429
    assert len(calls) == http_retry.MAX_ATTEMPTS
    assert sleeps.call_count == http_retry.MAX_ATTEMPTS - 1


def test_a_long_wait_is_capped_per_retry(sleeps):
    responses = [_Resp(429, "Retry in 900 seconds"), _Resp(200)]
    http_retry.send_with_throttle_retry(lambda: responses.pop(0), "test call")
    assert sleeps.call_args.args[0] == http_retry.MAX_WAIT_PER_RETRY_S


def test_total_waiting_budget_stops_retries(sleeps):
    # Each wait is capped at 120s; the total budget is 240s, so the third retry is not made.
    responses = [_Resp(429, "Retry in 900 seconds") for _ in range(4)] + [_Resp(200)]
    result = http_retry.send_with_throttle_retry(lambda: responses.pop(0), "test call")
    assert result.status_code == 429
    assert sleeps.call_count == 2
    assert len(responses) == 2


def test_non_throttling_errors_are_not_retried(sleeps):
    calls = []
    result = http_retry.send_with_throttle_retry(
        lambda: calls.append(1) or _Resp(500), "test call"
    )
    assert result.status_code == 500
    assert len(calls) == 1
    sleeps.assert_not_called()


def test_async_variant_retries_without_blocking():
    responses = [_Resp(429, "Retry in 3 seconds"), _Resp(200)]

    async def send():
        return responses.pop(0)

    with patch("src.services.powerbi.http_retry.asyncio.sleep") as sleep:

        async def fake_sleep(seconds):
            sleep.seconds = seconds

        sleep.side_effect = fake_sleep
        result = asyncio.run(
            http_retry.send_with_throttle_retry_async(send, "test call")
        )
    assert result.status_code == 200
    assert sleep.seconds == 4.0


# ── transient failures: timeouts, dropped connections, 502 / 503 / 504 ──────────────────────────────

_READ_TIMEOUT = (
    "HTTPSConnectionPool(host='api.powerbi.com', port=443): Read timed out. "
    "(read timeout=60)"
)


def _sender(*steps):
    """A ``send`` that raises or returns each step in turn, and counts its calls."""
    remaining = list(steps)
    calls = []

    def send():
        calls.append(1)
        step = remaining.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step

    return send, calls


def test_a_read_timeout_is_retried_and_the_second_answer_is_returned(sleeps):
    import requests

    send, calls = _sender(requests.exceptions.ReadTimeout(_READ_TIMEOUT), _Resp(200))
    result = http_retry.send_with_throttle_retry(send, "executeQueries")
    assert result.status_code == 200
    assert len(calls) == 2
    assert [c.args[0] for c in sleeps.call_args_list] == [2]


def test_a_call_that_keeps_timing_out_raises_the_last_error_after_the_attempts(sleeps):
    import requests

    errors = [
        requests.exceptions.ReadTimeout(_READ_TIMEOUT)
        for _ in range(http_retry.MAX_TRANSIENT_ATTEMPTS + 2)
    ]
    send, calls = _sender(*errors)
    with pytest.raises(requests.exceptions.ReadTimeout, match="Read timed out"):
        http_retry.send_with_throttle_retry(send, "executeQueries")
    assert len(calls) == http_retry.MAX_TRANSIENT_ATTEMPTS
    assert [c.args[0] for c in sleeps.call_args_list] == [2, 4]


@pytest.mark.parametrize("status", sorted(http_retry.TRANSIENT_STATUSES))
def test_gateway_errors_are_retried_and_the_last_response_is_returned(sleeps, status):
    send, calls = _sender(*[_Resp(status) for _ in range(5)])
    result = http_retry.send_with_throttle_retry(send, "test call")
    assert result.status_code == status
    assert len(calls) == http_retry.MAX_TRANSIENT_ATTEMPTS
    assert sleeps.call_count == http_retry.MAX_TRANSIENT_ATTEMPTS - 1


def test_a_gateway_error_followed_by_an_answer_is_the_answer(sleeps):
    send, calls = _sender(_Resp(503), _Resp(200))
    assert http_retry.send_with_throttle_retry(send, "test call").status_code == 200
    assert len(calls) == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404, 500])
def test_an_answer_that_would_not_change_is_not_retried(sleeps, status):
    send, calls = _sender(_Resp(status), _Resp(200))
    assert http_retry.send_with_throttle_retry(send, "test call").status_code == status
    assert len(calls) == 1
    sleeps.assert_not_called()


def test_an_error_that_is_not_a_network_failure_is_raised_at_once(sleeps):
    send, calls = _sender(ValueError("Not a valid Power BI / Entra id"), _Resp(200))
    with pytest.raises(ValueError):
        http_retry.send_with_throttle_retry(send, "test call")
    assert len(calls) == 1
    sleeps.assert_not_called()


def test_which_errors_count_as_transient():
    import httpx
    import requests

    for error in (
        requests.exceptions.ReadTimeout("t"),
        requests.exceptions.ConnectTimeout("t"),
        requests.exceptions.ConnectionError("reset"),
        requests.exceptions.ChunkedEncodingError("cut"),
        httpx.ReadTimeout("t"),
        httpx.ConnectError("refused"),
        httpx.RemoteProtocolError("closed"),
        TimeoutError("t"),
        ConnectionResetError("reset"),
    ):
        assert http_retry.is_transient_error(error), type(error).__name__
    for error in (
        requests.exceptions.HTTPError("401"),
        requests.exceptions.InvalidURL("bad"),
        httpx.HTTPStatusError("401", request=None, response=None),
        RuntimeError("API 1 (Relationships) HTTP 401"),
        ValueError("bad"),
    ):
        assert not http_retry.is_transient_error(error), type(error).__name__


def test_throttling_and_transient_failures_are_counted_apart(sleeps):
    import requests

    send, calls = _sender(
        _Resp(429, "", {"Retry-After": "1"}),
        requests.exceptions.ConnectionError("reset"),
        _Resp(429, "", {"Retry-After": "1"}),
        _Resp(504),
        _Resp(200),
    )
    assert http_retry.send_with_throttle_retry(send, "test call").status_code == 200
    assert len(calls) == 5


def test_the_log_names_the_error_class_and_never_its_text(sleeps, caplog):
    import requests

    secret_url = "https://example.com/?sig=not-for-the-log"
    send, _ = _sender(requests.exceptions.ConnectionError(secret_url), _Resp(200))
    with caplog.at_level("WARNING", logger="src.services.powerbi.http_retry"):
        http_retry.send_with_throttle_retry(send, "test call")
    assert "ConnectionError" in caplog.text
    assert "not-for-the-log" not in caplog.text


def test_async_variant_retries_a_timeout_without_blocking():
    import httpx

    steps = [httpx.ReadTimeout("timed out"), _Resp(502), _Resp(200)]
    waits = []

    async def send():
        step = steps.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step

    async def fake_sleep(seconds):
        waits.append(seconds)

    with (
        patch("src.services.powerbi.http_retry.asyncio.sleep", fake_sleep),
        patch("src.services.powerbi.http_retry.time.sleep") as blocking,
    ):
        result = asyncio.run(
            http_retry.send_with_throttle_retry_async(send, "test call")
        )
    assert result.status_code == 200
    assert waits == [2, 4]
    blocking.assert_not_called()


def test_async_variant_gives_up_and_raises():
    import httpx

    calls = []

    async def send():
        calls.append(1)
        raise httpx.ConnectError("refused")

    async def fake_sleep(_seconds):
        return None

    with patch("src.services.powerbi.http_retry.asyncio.sleep", fake_sleep):
        with pytest.raises(httpx.ConnectError):
            asyncio.run(http_retry.send_with_throttle_retry_async(send, "test call"))
    assert len(calls) == http_retry.MAX_TRANSIENT_ATTEMPTS
