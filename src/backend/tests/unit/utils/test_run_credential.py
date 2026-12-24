"""A spawned run resolves its credential once, on its own loop, and tools reuse it."""

import pytest

from src.utils import databricks_auth, run_credential
from src.utils.databricks_auth import AuthContext

WORKSPACE = "https://example.com"


@pytest.fixture(autouse=True)
def fresh_process(monkeypatch):
    run_credential.reset_run_credential()
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", True)
    monkeypatch.setattr(databricks_auth._databricks_auth, "_workspace_host", WORKSPACE)
    monkeypatch.setattr(
        "src.utils.user_context.UserContext.get_group_context", lambda: None
    )
    yield
    run_credential.reset_run_credential()


def _pat_lookup(monkeypatch, token="dapi-run"):
    calls = []

    async def database_pat(group_id):
        calls.append(group_id)
        return token

    monkeypatch.setattr(databricks_auth, "_database_pat", database_pat)
    return calls


@pytest.mark.asyncio
async def test_priming_resolves_the_credential_once_and_tools_reuse_it(monkeypatch):
    calls = _pat_lookup(monkeypatch)

    assert await databricks_auth.prime_run_credential() is True
    assert len(calls) == 1

    def no_more_lookups(group_id):
        raise AssertionError("a primed process must not look the PAT up again")

    monkeypatch.setattr(databricks_auth, "_database_pat", no_more_lookups)
    first = await databricks_auth.get_auth_context()
    second = await databricks_auth.get_auth_context()

    assert first.token == second.token == "dapi-run"
    assert first.workspace_url == WORKSPACE
    assert first is not second, "callers mutate the context, so each gets a copy"


@pytest.mark.asyncio
async def test_a_primed_renewable_credential_keeps_its_renewer(monkeypatch):
    renewer = lambda force: "renewed"  # noqa: E731
    context = AuthContext(
        token="t0", workspace_url=WORKSPACE, auth_method="pat", renew=renewer
    )

    async def fake_get_auth_context(*args, **kwargs):
        return context

    monkeypatch.setattr(databricks_auth, "get_auth_context", fake_get_auth_context)
    assert await databricks_auth.prime_run_credential() is True

    primed = await databricks_auth.get_auth_context()

    assert primed.renew is renewer


@pytest.mark.asyncio
async def test_a_different_group_is_not_served_the_primed_credential(monkeypatch):
    _pat_lookup(monkeypatch, token="dapi-run")
    await databricks_auth.prime_run_credential()
    other = _pat_lookup(monkeypatch, token="dapi-other")

    context = await databricks_auth.get_auth_context(group_id="other-group")

    assert other == ["other-group"], "the other group's PAT is looked up for it"
    assert context.token == "dapi-other"


@pytest.mark.asyncio
async def test_a_skip_db_auth_call_never_runs_the_pat_lookup(monkeypatch):
    calls = _pat_lookup(monkeypatch)
    await databricks_auth.prime_run_credential()
    primed_lookups = len(calls)

    await databricks_auth.get_auth_context(skip_db_auth=True)

    assert len(calls) == primed_lookups, "skip_db_auth never runs the PAT lookup"


@pytest.mark.asyncio
async def test_a_failed_prime_leaves_lookups_on_the_normal_path(monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("secret-detail")

    monkeypatch.setattr(databricks_auth, "get_auth_context", broken)

    assert await databricks_auth.prime_run_credential() is False
    assert run_credential.primed_credential(None) == (False, None)


@pytest.mark.asyncio
async def test_open_child_database_primes_the_credential(monkeypatch):
    from src.services.execution import subprocess_bootstrap
    from src.services.settings import engine_settings_loader

    seen = []

    async def activate():
        return False

    async def prime():
        seen.append("primed")
        return True

    async def load():
        seen.append("settings")

    monkeypatch.setattr(
        "src.db.database_router.activate_lakebase_in_subprocess", activate
    )
    monkeypatch.setattr(engine_settings_loader, "load", load)
    monkeypatch.setattr(databricks_auth, "prime_run_credential", prime)

    await subprocess_bootstrap.open_child_database()

    assert seen == ["settings", "primed"], "priming follows the settings load"
