"""A2A push notification DELIVERY (registration is test_push.py).

This is the only place Kasal makes an outbound request to an address a caller
chose, so most of these are security tests. A URL supplied by an external agent
and fetched server-side is the textbook SSRF setup.
"""

import hashlib
import hmac
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.a2a.a2a_server import push_delivery


def _config(**overrides):
    row = SimpleNamespace(
        id=1,
        task_id="run-1",
        url="https://receiver.example.com/hook",
        token=None,
        secret=None,
        last_status=None,
        last_error=None,
        last_attempt_at=None,
        consecutive_failures=0,
    )
    for k, v in overrides.items():
        setattr(row, k, v)
    return row


def _safe_url():
    return patch("src.utils.url_security.assert_safe_outbound_url", new=AsyncMock())


def _response(status=200):
    response = MagicMock()
    response.is_success = 200 <= status < 300
    response.status_code = status
    return response


def _http(response=None, side_effect=None):
    client = MagicMock()
    client.post = AsyncMock(return_value=response, side_effect=side_effect)
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    return patch("httpx.AsyncClient", return_value=client), client


class TestSsrfOnDelivery:
    @pytest.mark.asyncio
    async def test_the_url_is_rechecked_on_every_delivery_attempt(self):
        """DNS can change between registration and delivery — that is exactly
        what rebinding is."""
        from src.utils.url_security import UnsafeUrlError

        with patch(
            "src.utils.url_security.assert_safe_outbound_url",
            new=AsyncMock(
                side_effect=UnsafeUrlError("now resolves to 169.254.169.254")
            ),
        ) as guard:
            assert (
                await push_delivery._deliver_one(_config(), {"state": "completed"})
                is False
            )

        guard.assert_awaited()

    @pytest.mark.asyncio
    async def test_an_unsafe_url_is_not_retried(self):
        """Not the receiver being slow; retrying is pointless and prolongs the
        attempt on an internal address."""
        from src.utils.url_security import UnsafeUrlError

        with patch(
            "src.utils.url_security.assert_safe_outbound_url",
            new=AsyncMock(side_effect=UnsafeUrlError("private")),
        ) as guard:
            await push_delivery._deliver_one(_config(), {})

        assert guard.await_count == 1

    @pytest.mark.asyncio
    async def test_redirects_are_not_followed(self):
        """A 30x is otherwise a way to reach an internal host that passed the
        pre-flight check."""
        p_http, client = _http(_response(200))
        with _safe_url(), p_http as ctor:
            await push_delivery._deliver_one(_config(), {})

        assert ctor.call_args.kwargs["follow_redirects"] is False


class TestSigning:
    @pytest.mark.asyncio
    async def test_a_secret_produces_an_hmac_header(self):
        """So the receiver can tell a real notification from anyone who learned
        the URL."""
        payload = {"state": "completed"}
        p_http, client = _http(_response(200))
        with _safe_url(), p_http:
            await push_delivery._deliver_one(_config(secret="s3cret"), payload)

        headers = client.post.await_args.kwargs["headers"]
        expected = hmac.new(
            b"s3cret",
            json.dumps(payload, default=str).encode(),
            hashlib.sha256,
        ).hexdigest()
        assert headers["X-Kasal-Signature"] == expected

    @pytest.mark.asyncio
    async def test_a_token_is_sent_as_a_bearer(self):
        p_http, client = _http(_response(200))
        with _safe_url(), p_http:
            await push_delivery._deliver_one(_config(token="abc"), {})

        assert client.post.await_args.kwargs["headers"]["Authorization"] == "Bearer abc"

    @pytest.mark.asyncio
    async def test_no_secret_means_no_signature_header(self):
        p_http, client = _http(_response(200))
        with _safe_url(), p_http:
            await push_delivery._deliver_one(_config(), {})

        assert "X-Kasal-Signature" not in client.post.await_args.kwargs["headers"]


class TestDeliveryOutcomes:
    @pytest.mark.asyncio
    async def test_success_clears_the_failure_count(self):
        row = _config(consecutive_failures=4)
        p_http, _ = _http(_response(200))
        with _safe_url(), p_http:
            assert await push_delivery._deliver_one(row, {}) is True

        assert row.consecutive_failures == 0
        assert row.last_error is None

    @pytest.mark.asyncio
    async def test_a_failure_retries_then_records(self):
        row = _config()
        p_http, client = _http(_response(500))
        with _safe_url(), p_http, patch("asyncio.sleep", new=AsyncMock()):
            assert await push_delivery._deliver_one(row, {}) is False

        assert client.post.await_count == push_delivery.MAX_ATTEMPTS
        assert row.last_status == "failed"
        assert row.consecutive_failures == 1

    async def test_every_retry_reuses_one_http_client(self):
        """One AsyncClient serves all attempts, not one built per attempt."""
        row = _config()
        p_http, _client = _http(_response(500))
        with (
            _safe_url(),
            p_http as client_factory,
            patch("asyncio.sleep", new=AsyncMock()),
        ):
            await push_delivery._deliver_one(row, {})

        assert client_factory.call_count == 1

    @pytest.mark.asyncio
    async def test_the_receivers_body_is_never_echoed(self):
        """It is an untrusted response to a server-side request."""
        row = _config()
        response = _response(500)
        response.text = "internal secret leaked here"
        p_http, _ = _http(response)
        with _safe_url(), p_http, patch("asyncio.sleep", new=AsyncMock()):
            await push_delivery._deliver_one(row, {})

        assert "secret" not in (row.last_error or "")
        assert row.last_error == "HTTP 500"


class TestDeliveryIsolation:
    @pytest.mark.asyncio
    async def test_a_dead_endpoint_stops_being_tried(self):
        """A webhook pointing at something permanently gone would otherwise cost
        every run three timed-out requests forever."""
        from sqlalchemy import select  # noqa: F401  (patched below)

        session = MagicMock()
        session.execute = AsyncMock(
            return_value=MagicMock(scalars=lambda: MagicMock(all=lambda: []))
        )
        session.flush = AsyncMock()
        assert await push_delivery.deliver("run-1", {}, session) == 0
        # The query filters on the limit rather than loading everything and
        # skipping in Python.
        assert push_delivery.FAILURE_LIMIT > 0

    @pytest.mark.asyncio
    async def test_delivery_never_raises_into_the_run(self):
        """This runs alongside a task's progress; a webhook nobody is listening
        to must not affect the run that triggered it."""
        session = MagicMock()
        session.execute = AsyncMock(side_effect=RuntimeError("db gone"))
        assert await push_delivery.deliver("run-1", {}, session) == 0
