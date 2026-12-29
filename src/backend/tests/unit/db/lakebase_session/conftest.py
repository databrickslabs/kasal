"""Every lakebase_session test starts with no global factory, no SPN cache and a clean environment."""

import pytest


# ---------------------------------------------------------------------------
# Module-level isolation fixture: prevents cross-file env-var contamination
# (e.g. DATABRICKS_HOST set by other test files leaking into these tests).
# ---------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def _isolate_lakebase_env(monkeypatch):
    """Reset environment variables and module globals that affect lakebase behaviour."""
    import src.db.lakebase_credentials as _creds
    import src.db.lakebase_session as _mod

    # Save and reset the module-level global factory
    _orig = _mod._lakebase_factory
    _mod._lakebase_factory = None

    # Reset the SPN creds cache so a populated entry from one test can't make
    # another take the SPN path (the cache is the race-safe fallback).
    _orig_cache = dict(_creds._SPN_CREDS_CACHE)
    _creds._SPN_CREDS_CACHE.clear()

    # Remove env vars that change code paths inside lakebase_session
    for _var in (
        "USE_NULLPOOL",
        "KASAL_LAKEBASE_RESOURCE",
        "DATABRICKS_APP_NAME",
        "DATABRICKS_HOST",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "DATABRICKS_TOKEN",
        "DATABRICKS_API_KEY",
    ):
        monkeypatch.delenv(_var, raising=False)
    # The instance an unnamed factory/session resolves to (the Apps binding).
    monkeypatch.setenv("KASAL_LAKEBASE_RESOURCE", "test-instance")

    yield

    _mod._lakebase_factory = _orig
    _creds._SPN_CREDS_CACHE.clear()
    _creds._SPN_CREDS_CACHE.update(_orig_cache)
