"""DatabricksRetryLLM sends a current CLI-profile token after an hour, in one call and without a retry."""

import asyncio
from unittest.mock import patch

import pytest

from src.core.llm.transport import OpenAICompletion
from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM
from src.utils import databricks_auth, run_credential
from tests.unit.utils.test_primed_credential_renewal import (
    ONE_HOUR_AND_A_MINUTE,
    WORKSPACE,
    FakeCliProfile,
)


@pytest.fixture
def primed_run(monkeypatch):
    """A child run primed on a CLI profile at t0, with the parent call faked.

    The fake parent call sends a token to the "server": it fails with a 401 when the
    token has expired on the fake clock, and answers otherwise.
    """
    run_credential.reset_run_credential()
    profile = FakeCliProfile()
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", True)
    monkeypatch.setattr(databricks_auth._databricks_auth, "_workspace_host", WORKSPACE)
    monkeypatch.setattr(
        "src.utils.user_context.UserContext.get_group_context", lambda: None
    )
    monkeypatch.setattr(
        databricks_auth, "local_dev_credential", lambda: (profile.token, profile.renew)
    )

    async def no_pat(group_id):
        return None

    monkeypatch.setattr(databricks_auth, "_database_pat", no_pat)
    asyncio.run(databricks_auth.prime_run_credential())

    def forbidden(group_id):
        raise AssertionError("a primed run must not read the database")

    monkeypatch.setattr(databricks_auth, "_database_pat", forbidden)

    attempts = []

    def send(self):
        token = self.client.api_key
        attempts.append(token)
        if not profile.is_valid(token):
            raise Exception("401 Unauthorized: token expired")
        return "ok"

    def fake_call(self, *args, **kwargs):
        return send(self)

    async def fake_acall(self, *args, **kwargs):
        return send(self)

    monkeypatch.setattr(OpenAICompletion, "call", fake_call)
    monkeypatch.setattr(OpenAICompletion, "acall", fake_acall)

    with patch("litellm.request_timeout", 120.0):
        llm = DatabricksRetryLLM(model="databricks/test-model", api_key="cli-1")
    yield profile, llm, attempts
    run_credential.reset_run_credential()


def test_after_expiry_a_call_is_sent_once_with_the_current_token(primed_run):
    profile, llm, attempts = primed_run
    profile.advance(ONE_HOUR_AND_A_MINUTE)

    with patch(
        "src.services.llm.handlers.databricks_retry_llm.refresh_llm_token"
    ) as refresh:
        result = llm.call("hello")

    assert result == "ok"
    assert attempts == [profile.token] != ["cli-1"]
    refresh.assert_not_called()


def test_the_async_path_is_also_one_call_with_the_current_token(primed_run):
    profile, llm, attempts = primed_run
    profile.advance(ONE_HOUR_AND_A_MINUTE)

    with patch(
        "src.services.llm.handlers.databricks_retry_llm.refresh_llm_token"
    ) as refresh:
        result = asyncio.run(llm.acall("hello"))

    assert result == "ok"
    assert attempts == [profile.token]
    refresh.assert_not_called()


def test_before_expiry_the_construction_token_is_kept(primed_run):
    profile, llm, attempts = primed_run

    assert llm.call("hello") == "ok"

    assert attempts == ["cli-1"]
