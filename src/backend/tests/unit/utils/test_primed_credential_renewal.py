"""A primed CLI-profile credential serves a current token an hour into the run, without a DB read."""

import pytest

from src.utils import databricks_auth, run_credential
from src.utils.credential_renewal import RenewalError

WORKSPACE = "https://example.com"
LIFETIME_SECONDS = 3600
RENEW_MARGIN_SECONDS = 300
ONE_HOUR_AND_A_MINUTE = 61 * 60


class FakeCliProfile:
    """Stands in for the SDK's profile provider on a fake clock.

    Each token lives ``LIFETIME_SECONDS``; a non-forcing ask renews it once it is
    within ``RENEW_MARGIN_SECONDS`` of expiry, as the SDK does; a forcing ask always
    renews. ``is_valid`` is what a server would check.
    """

    def __init__(self):
        self.now = 0.0
        self.issued = 0
        self.forced_renewals = 0
        self.fail = False
        self.expiry = {}
        self.token = None
        self._issue()

    def _issue(self):
        self.issued += 1
        self.token = f"cli-{self.issued}"
        self.expiry[self.token] = self.now + LIFETIME_SECONDS

    def renew(self, force):
        if self.fail:
            raise RenewalError("the CLI profile could not sign in (ValueError)")
        if force:
            self.forced_renewals += 1
            self._issue()
        elif self.now >= self.expiry[self.token] - RENEW_MARGIN_SECONDS:
            self._issue()
        return self.token

    def advance(self, seconds):
        self.now += seconds

    def is_valid(self, token):
        return token in self.expiry and self.now < self.expiry[token]


@pytest.fixture
def profile(monkeypatch):
    run_credential.reset_run_credential()
    fake = FakeCliProfile()
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", True)
    monkeypatch.setattr(databricks_auth._databricks_auth, "_workspace_host", WORKSPACE)
    monkeypatch.setattr(
        "src.utils.user_context.UserContext.get_group_context", lambda: None
    )
    monkeypatch.setattr(
        databricks_auth,
        "local_dev_credential",
        lambda: (fake.token, fake.renew),
    )

    async def no_pat(group_id):
        return None

    monkeypatch.setattr(databricks_auth, "_database_pat", no_pat)
    yield fake
    run_credential.reset_run_credential()


def _forbid_database(monkeypatch):
    def database_pat(group_id):
        raise AssertionError("a primed run must not read the database")

    monkeypatch.setattr(databricks_auth, "_database_pat", database_pat)


@pytest.mark.asyncio
async def test_an_hour_into_the_run_the_primed_profile_token_is_renewed(
    profile, monkeypatch
):
    assert await databricks_auth.prime_run_credential() is True
    started = await databricks_auth.get_auth_context()
    assert started.token == "cli-1"

    profile.advance(ONE_HOUR_AND_A_MINUTE)
    _forbid_database(monkeypatch)
    later = await databricks_auth.get_auth_context()

    assert later.token == profile.token != "cli-1"
    assert profile.is_valid(later.token)
    assert later.workspace_url == WORKSPACE


@pytest.mark.asyncio
async def test_the_renewed_context_keeps_its_label_and_renewer(profile, monkeypatch):
    unprimed = await databricks_auth.get_auth_context()
    await databricks_auth.prime_run_credential()
    profile.advance(ONE_HOUR_AND_A_MINUTE)
    _forbid_database(monkeypatch)

    primed = await databricks_auth.get_auth_context()

    assert primed.auth_method == unprimed.auth_method == "pat"
    assert primed.renew is not None
    assert primed is not await databricks_auth.get_auth_context()


@pytest.mark.asyncio
async def test_a_failed_renewal_keeps_the_primed_token_for_the_401_path(
    profile, monkeypatch
):
    await databricks_auth.prime_run_credential()
    profile.advance(ONE_HOUR_AND_A_MINUTE)
    profile.fail = True
    _forbid_database(monkeypatch)

    context = await databricks_auth.get_auth_context()

    assert context is not None
    assert context.token == "cli-1"
    assert profile.forced_renewals == 0


@pytest.mark.asyncio
async def test_a_static_primed_pat_is_served_unchanged(monkeypatch):
    run_credential.reset_run_credential()
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", True)
    monkeypatch.setattr(databricks_auth._databricks_auth, "_workspace_host", WORKSPACE)
    monkeypatch.setattr(
        "src.utils.user_context.UserContext.get_group_context", lambda: None
    )

    async def pat(group_id):
        return "dapi-run"

    monkeypatch.setattr(databricks_auth, "_database_pat", pat)
    await databricks_auth.prime_run_credential()
    _forbid_database(monkeypatch)

    context = await databricks_auth.get_auth_context()

    assert context.token == "dapi-run"
    assert context.renew is None
    run_credential.reset_run_credential()
