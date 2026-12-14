"""A long run's SQL statements are signed in again per request.

A headless run that signs in with a CLI profile outlasts the profile's OAuth
token (about an hour). A header dict captured once at the start then fails with
``Invalid Token``; these tests pin that every statement and poll asks for the
header again, and that PAT, service-principal and OBO headers pass through
unchanged.
"""

import pytest
import requests

from src.config.settings import Settings
from src.services.tools import metric_view_deployer_tool as deployer_module
from src.services.tools import ucmv_reconciliation_tool as reconciliation
from src.services.tools.metric_view_deployer_tool import (
    MetricViewDeployerTool,
    SignInError,
)
from src.utils import local_profile_auth
from src.utils.databricks_auth import AuthContext

WORKSPACE = "https://example.com"


class FakeResponse:
    def __init__(self, body: dict, status: int = 200) -> None:
        self.status_code = status
        self._body = body

    def json(self) -> dict:
        return self._body


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0


class FakeProfileConfig:
    """Stands in for the SDK profile config: its token expires after an hour and
    is renewed on the first use after that, as the SDK does."""

    LIFETIME = 3600.0

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self._issued = 0
        self._token = ""
        self._expires = 0.0

    def authenticate(self) -> dict[str, str]:
        if not self._token or self._clock.now >= self._expires:
            self._issued += 1
            self._token = f"fake-token-{self._issued}"
            self._expires = self._clock.now + self.LIFETIME
        return {"Authorization": f"Bearer {self._token}"}


class FakeHttp:
    """Records each request's Authorization header; answers a statement RUNNING
    once, then SUCCEEDED, so one poll happens."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, str]] = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.seen.append(("POST", headers["Authorization"]))
        return FakeResponse({"statement_id": "s1", "status": {"state": "RUNNING"}})

    def get(self, url, headers=None, timeout=None):
        self.seen.append(("GET", headers["Authorization"]))
        return FakeResponse({"status": {"state": "SUCCEEDED"}})


@pytest.fixture
def http(monkeypatch) -> FakeHttp:
    fake = FakeHttp()
    monkeypatch.setattr(requests, "post", fake.post)
    monkeypatch.setattr(requests, "get", fake.get)
    monkeypatch.setattr(deployer_module.time, "sleep", lambda seconds: None)
    return fake


@pytest.fixture
def profile_clock(monkeypatch) -> FakeClock:
    clock = FakeClock()
    config = FakeProfileConfig(clock)
    monkeypatch.setattr(local_profile_auth, "_profile_config", lambda profile: config)
    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "work")
    monkeypatch.setattr("src.core.databricks_app.is_databricks_app", lambda: False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("DATABRICKS_API_KEY", raising=False)
    return clock


def _profile_auth(host_override=None, timeout=30):
    """``resolve_tool_auth`` as the tools use it, signing in with the profile."""
    return AuthContext(
        token=local_profile_auth.profile_token("work"),
        workspace_url=WORKSPACE,
        auth_method="pat",
    )


@pytest.fixture
def profile_auth(monkeypatch, profile_clock):
    monkeypatch.setattr(
        "src.services.tools.databricks_tool_utils.resolve_tool_auth", _profile_auth
    )
    monkeypatch.setattr(
        "src.utils.url_security.is_trusted_databricks_host", lambda url: True
    )
    return profile_clock


def _open_run_sql(tool: MetricViewDeployerTool):
    run_sql, error = tool._open_session(
        deployer_module._RunOptions(
            catalog="main",
            schema="default",
            host_override=None,
            warehouse_id="wh-1",
            preserve_grants=False,
            group_by=None,
            timing=False,
            slow_s=5.0,
        )
    )
    assert error is None
    return run_sql


def test_statements_after_expiry_are_signed_with_the_renewed_token(http, profile_auth):
    """The reported failure: a statement sent after the first hour carries a new
    token, not the one captured at the start of the run."""
    run_sql = _open_run_sql(MetricViewDeployerTool())

    assert run_sql("SELECT 1")["success"] is True
    first_token = http.seen[0][1]

    profile_auth.now += FakeProfileConfig.LIFETIME + 1
    assert run_sql("SELECT 2")["success"] is True

    later = [header for _, header in http.seen[2:]]
    assert later, "the second statement sent requests"
    assert all(header != first_token for header in later)
    assert all(header.startswith("Bearer fake-token-") for header in later)


def test_each_request_of_a_statement_asks_for_headers_again(http):
    calls: list[int] = []

    def headers() -> dict:
        calls.append(1)
        return {"Authorization": f"Bearer t{len(calls)}"}

    result = MetricViewDeployerTool._execute_sql_sync(
        "SELECT 1", WORKSPACE, "wh-1", headers
    )

    assert result["success"] is True
    assert len(calls) == len(http.seen) == 2  # the POST and one poll
    assert [header for _, header in http.seen] == ["Bearer t1", "Bearer t2"]


def test_a_static_header_dict_is_still_sent_unchanged(http):
    """PAT and service-principal headers have always been a plain dict; a dict
    is still accepted and sent as it is."""
    headers = {"Authorization": "Bearer static", "Content-Type": "application/json"}

    result = MetricViewDeployerTool._execute_sql_sync(
        "SELECT 1", WORKSPACE, "wh-1", headers
    )

    assert result["success"] is True
    assert {header for _, header in http.seen} == {"Bearer static"}


def test_a_sign_in_that_fails_mid_run_sends_no_request(http, monkeypatch):
    tool = MetricViewDeployerTool()
    calls = {"n": 0}

    def fail_after_first(host_override=None, timeout=30):
        calls["n"] += 1
        if calls["n"] > 1:
            raise RuntimeError("token refresh went wrong: secret-value-xyz")
        return AuthContext(token="first", workspace_url=WORKSPACE, auth_method="pat")

    monkeypatch.setattr(tool, "_authenticate", fail_after_first)
    monkeypatch.setattr(
        "src.utils.url_security.is_trusted_databricks_host", lambda url: True
    )
    run_sql = _open_run_sql(tool)

    result = run_sql("SELECT 2")

    assert result["success"] is False
    assert result["state"] == "AUTH"
    assert "secret-value-xyz" not in result["error"]
    assert http.seen == []  # no request leaves with a stale or missing token


def test_a_sign_in_that_moves_to_another_workspace_sends_no_request(http, monkeypatch):
    tool = MetricViewDeployerTool()
    monkeypatch.setattr(
        "src.utils.url_security.is_trusted_databricks_host", lambda url: True
    )
    monkeypatch.setattr(
        tool,
        "_authenticate",
        lambda host_override=None, timeout=30: AuthContext(
            token="t", workspace_url=WORKSPACE, auth_method="pat"
        ),
    )
    run_sql = _open_run_sql(tool)
    monkeypatch.setattr(
        tool,
        "_authenticate",
        lambda host_override=None, timeout=30: AuthContext(
            token="other", workspace_url="https://example.org", auth_method="pat"
        ),
    )

    result = run_sql("SELECT 1")

    assert result["state"] == "AUTH"
    assert http.seen == []


@pytest.mark.parametrize("method", ["pat", "service_principal", "obo"])
def test_request_headers_are_the_resolved_credentials_for_every_method(
    monkeypatch, method
):
    """Each credential method sends its own bearer token, as before. OBO and SPN
    are resolved by the same chain, so the deployer's per-request sign-in sends
    whichever token that chain returns."""
    context = AuthContext(
        token=f"{method}-token", workspace_url=WORKSPACE, auth_method=method
    )
    tool = MetricViewDeployerTool()
    monkeypatch.setattr(
        tool, "_authenticate", lambda host_override=None, timeout=30: context
    )

    headers = tool._request_headers(None, WORKSPACE)

    assert headers["Authorization"] == f"Bearer {method}-token"
    assert "User-Agent" in headers


def test_request_headers_refuse_a_failing_sign_in_without_its_text(monkeypatch):
    tool = MetricViewDeployerTool()

    def boom(host_override=None, timeout=30):
        raise RuntimeError("leaks secret-value-xyz")

    monkeypatch.setattr(tool, "_authenticate", boom)

    with pytest.raises(SignInError) as caught:
        tool._request_headers(None, WORKSPACE)
    assert "secret-value-xyz" not in str(caught.value)


def test_reconciliation_poll_asks_for_headers_again(http, monkeypatch):
    calls = {"n": 0}

    def headers() -> dict:
        calls["n"] += 1
        return {"Authorization": f"Bearer poll-{calls['n']}"}

    reconciliation.wait_for_statement(WORKSPACE, "s1", headers)

    assert calls["n"] >= 1
    assert http.seen[0][0] == "GET"
    assert http.seen[0][1] == "Bearer poll-1"


def test_crew_child_reads_the_profile_from_its_environment(monkeypatch):
    """The crew subprocess inherits KASAL_LOCAL_PROFILE from the environment and
    no token is copied into it; the child's settings read the profile name."""
    monkeypatch.setenv("KASAL_LOCAL_PROFILE", "work")

    assert Settings().KASAL_LOCAL_PROFILE == "work"
