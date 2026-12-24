"""A2A push notification REGISTRATION (delivery is test_push_delivery.py).

This is the only place Kasal makes an outbound request to an address a caller
chose, so most of these are security tests. A URL supplied by an external agent
and fetched server-side is the textbook SSRF setup.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.a2a.a2a_server import push
from src.services.external.identity import ExternalCaller


class _Ctx:
    group_ids = ["acme_corp"]
    group_email = "agent@example.com"
    access_token = "tok"
    user_role = "admin"
    highest_role = "admin"
    current_user = None
    primary_group_id = "acme_corp"


def _caller():
    return ExternalCaller(
        group_context=_Ctx(), protocol="a2a", identifier="agent@example.com"
    )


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


class TestSsrf:
    @pytest.mark.asyncio
    async def test_an_unsafe_url_is_refused_at_registration(self):
        """Refusing now is the difference between a caller who fixes it and one
        who waits for a notification that never comes."""
        from src.utils.url_security import UnsafeUrlError

        with patch(
            "src.utils.url_security.assert_safe_outbound_url",
            new=AsyncMock(side_effect=UnsafeUrlError("loopback")),
        ):
            with pytest.raises(ValueError, match="not permitted"):
                await push.register(
                    _caller(), "run-1", "http://127.0.0.1/hook", session=MagicMock()
                )


class TestIsolationAndHygiene:
    @pytest.mark.asyncio
    async def test_registering_on_a_task_you_cannot_see_is_refused(self):
        """Otherwise this is a way to attach a webhook to another workspace's
        run and watch it."""
        with (
            _safe_url(),
            patch(
                "src.services.external.invocation.run_status",
                new=AsyncMock(return_value=None),
            ),
        ):
            with pytest.raises(push.PushConfigNotFound):
                await push.register(
                    _caller(),
                    "someone-elses",
                    "https://x.example.com",
                    session=MagicMock(),
                )

    def test_tokens_and_secrets_are_never_returned(self):
        """A caller that registered them has them; nothing else should read
        them back."""
        rendered = push._to_dict(_config(token="abc", secret="s3cret"))
        assert "token" not in rendered
        assert "secret" not in rendered
        assert rendered["authenticated"] is True
