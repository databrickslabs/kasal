"""Credentials asked again per use: bounded, loop-free, and without the database."""

import threading
import time

import pytest

from src.utils import credential_renewal, local_profile_auth
from src.utils.credential_renewal import (
    RenewalError,
    bearer_headers,
    current_token,
    run_bounded,
)
from src.utils.databricks_auth import AuthContext

WORKSPACE = "https://example.com"


def _auth(renew=None, token="static"):
    return AuthContext(
        token=token, workspace_url=WORKSPACE, auth_method="pat", renew=renew
    )


def test_a_static_credential_sends_its_token_unchanged():
    assert current_token(_auth()) == "static"


def test_a_renewable_credential_is_asked_again_each_time_with_the_force_flag():
    calls = []

    def renew(force):
        calls.append(force)
        return f"fresh-{len(calls)}"

    auth = _auth(renew)

    assert current_token(auth) == "fresh-1"
    assert current_token(auth, force=True) == "fresh-2"
    assert calls == [False, True]


def test_a_renewal_failure_names_the_type_only():
    def renew(force):
        raise ValueError("secret-value-xyz")

    with pytest.raises(RenewalError) as caught:
        current_token(_auth(renew))
    assert "ValueError" in str(caught.value)
    assert "secret-value-xyz" not in str(caught.value)


def test_a_renewal_that_gives_no_token_is_a_failure():
    with pytest.raises(RenewalError):
        current_token(_auth(lambda force: ""))


def test_a_renewal_that_stalls_times_out_instead_of_blocking(monkeypatch):
    monkeypatch.setattr(credential_renewal, "RENEW_TIMEOUT_SECONDS", 0.2)
    gate = threading.Event()
    try:
        started = time.monotonic()
        with pytest.raises(RenewalError, match="did not finish"):
            current_token(_auth(lambda force: gate.wait(30) and "late"))
        assert time.monotonic() - started < 5
    finally:
        gate.set()


def test_run_bounded_returns_the_value_of_a_call_that_finishes():
    assert run_bounded(lambda: 41 + 1, timeout=5) == 42


def test_run_bounded_reraises_the_call_error():
    def fails():
        raise KeyError("boom")

    with pytest.raises(KeyError):
        run_bounded(fails, timeout=5)


def test_bearer_headers_carry_the_renewed_token():
    auth = _auth(lambda force: "renewed")

    headers = bearer_headers(auth)

    assert headers["Authorization"] == "Bearer renewed"
    assert headers["Content-Type"] == "application/json"


def test_the_renewal_runs_without_the_database_or_a_running_loop():
    """A renewer must work when called from a thread that owns no event loop and
    while another thread holds a loop: it only calls the SDK."""
    import asyncio

    seen = {}

    def renew(force):
        try:
            asyncio.get_running_loop()
            seen["loop"] = True
        except RuntimeError:
            seen["loop"] = False
        return "t"

    assert current_token(_auth(renew)) == "t"
    assert seen["loop"] is False


def test_a_forced_profile_renewal_starts_from_a_fresh_sdk_config(monkeypatch):
    configs = []

    class Config:
        def __init__(self, label):
            self.label = label

        def authenticate(self):
            return {"Authorization": f"Bearer {self.label}"}

    def make_config(profile):
        config = Config(f"{profile}-{len(configs)}")
        configs.append(config)
        return config

    monkeypatch.setattr(local_profile_auth, "_configs", {})
    monkeypatch.setattr(
        "databricks.sdk.core.Config", lambda profile: make_config(profile)
    )

    first = local_profile_auth.profile_token("work")
    again = local_profile_auth.profile_token("work")
    forced = local_profile_auth.profile_token("work", force=True)

    assert first == again == "work-0"
    assert forced == "work-1", "force must drop the cached SDK config"


def test_a_profile_that_cannot_sign_in_raises_renewal_error_without_its_text(
    monkeypatch,
):
    class Broken:
        def authenticate(self):
            raise ValueError("secret-detail-that-must-not-leak")

    monkeypatch.setattr(local_profile_auth, "_profile_config", lambda profile: Broken())

    with pytest.raises(RenewalError) as caught:
        local_profile_auth.profile_token("work")
    assert "secret-detail" not in str(caught.value)


def _no_app_no_env_pat(monkeypatch):
    monkeypatch.setattr("src.utils.databricks_app.is_databricks_app", lambda: False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("DATABRICKS_API_KEY", raising=False)


def test_no_profile_and_no_pat_means_no_token_and_no_renewer(monkeypatch):
    from src.utils import databricks_auth

    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "")
    _no_app_no_env_pat(monkeypatch)
    assert databricks_auth.local_dev_credential() == (None, None)


def test_an_exported_pat_is_static_and_gets_no_renewer(monkeypatch):
    from src.utils import databricks_auth

    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "work")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-exported")
    assert databricks_auth.local_dev_credential() == ("dapi-exported", None)


def test_a_profile_token_gets_a_renewer(monkeypatch):
    from src.utils import databricks_auth

    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "work")
    _no_app_no_env_pat(monkeypatch)
    monkeypatch.setattr(
        local_profile_auth, "profile_token", lambda profile, force=False: "via-profile"
    )

    token, renewer = databricks_auth.local_dev_credential()

    assert token == "via-profile"
    assert renewer is not None
    assert renewer(False) == "via-profile"
