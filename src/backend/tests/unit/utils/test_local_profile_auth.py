"""The local CLI-profile credential is asked again on every use, so it outlives one hour."""

import pytest

from src.utils import databricks_auth, local_profile_auth


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0


class FakeProfileConfig:
    """Stands in for the SDK's profile config: a token that expires after an hour.

    The SDK renews a token when it is near expiry; this fake does the same, so
    the test sees what the run sees: the same call returns a fresh token later.
    """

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


@pytest.fixture
def clock(monkeypatch):
    fake = FakeClock()
    config = FakeProfileConfig(fake)
    monkeypatch.setattr(local_profile_auth, "_profile_config", lambda profile: config)
    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "work")
    monkeypatch.setattr("src.utils.databricks_app.is_databricks_app", lambda: False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("DATABRICKS_API_KEY", raising=False)
    return fake


def test_the_token_is_renewed_after_the_first_hour(clock):
    first = local_profile_auth.local_profile_token()
    clock.now = 3500.0
    assert local_profile_auth.local_profile_token() == first
    clock.now = 3601.0
    later = local_profile_auth.local_profile_token()
    assert later != first, "a run past the CLI token's hour must get a fresh token"


def test_local_dev_pat_uses_the_profile_when_no_pat_is_exported(clock):
    assert databricks_auth.local_dev_pat() == "fake-token-1"
    clock.now = 4000.0
    assert databricks_auth.local_dev_pat() == "fake-token-2"


def test_an_exported_pat_still_wins_over_the_profile(monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-exported")
    assert databricks_auth.local_dev_pat() == "dapi-exported"


def test_no_profile_configured_means_no_token(monkeypatch):
    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "")
    monkeypatch.setattr("src.utils.databricks_app.is_databricks_app", lambda: False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("DATABRICKS_API_KEY", raising=False)
    assert local_profile_auth.local_profile_token() is None


def test_a_profile_that_cannot_sign_in_gives_none_without_its_text(monkeypatch, caplog):
    class Broken:
        def authenticate(self):
            raise ValueError("secret-detail-that-must-not-leak")

    monkeypatch.setattr(local_profile_auth, "_profile_config", lambda profile: Broken())
    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "work")
    with caplog.at_level("WARNING"):
        assert local_profile_auth.local_profile_token() is None
    assert "secret-detail-that-must-not-leak" not in caplog.text
    assert "ValueError" in caplog.text


def test_inside_databricks_apps_the_profile_is_never_used(monkeypatch):
    monkeypatch.setattr("src.utils.databricks_app.is_databricks_app", lambda: True)
    monkeypatch.setattr(local_profile_auth.settings, "KASAL_LOCAL_PROFILE", "work")
    monkeypatch.setattr(
        local_profile_auth,
        "_profile_config",
        lambda profile: pytest.fail("must not sign in inside Databricks Apps"),
    )
    assert databricks_auth.local_dev_pat() is None
