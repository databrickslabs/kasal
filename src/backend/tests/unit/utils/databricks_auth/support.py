"""Builders shared by the Databricks auth suites."""

import pytest

from src.utils.databricks_auth import DatabricksAuth, _databricks_auth


def make_auth(**kwargs):
    auth = DatabricksAuth()
    for k, v in kwargs.items():
        setattr(auth, f"_{k}", v)
    return auth


def one_session(session):
    """An async generator yielding *session* once.

    The auth lookups consume `async for session in get_smart_db_session()` — the
    router — rather than the raw per-process async_session_factory snapshot, so
    the fake has to be a generator, not a context manager.
    """

    async def _gen():
        yield session

    return _gen()


class AuthContextCase:
    """get_auth_context tests share a cleared OBO/PAT cache and the singleton's saved state (not collected)."""

    @pytest.fixture(autouse=True)
    def _clear_obo_cache(self):
        # The OBO validation cache (PERF-006) is module-global and keyed by
        # token hash; tests in this class reuse token strings, so clear it
        # around every test to keep them independent.
        from src.utils import databricks_auth as m

        m._OBO_VALIDATION_CACHE.clear()
        m._PAT_TOKEN_CACHE.clear()
        yield
        m._OBO_VALIDATION_CACHE.clear()
        m._PAT_TOKEN_CACHE.clear()

    def _save(self):
        return {
            k: getattr(_databricks_auth, f"_{k}")
            for k in [
                "workspace_host",
                "client_id",
                "client_secret",
                "service_token",
                "config_loaded",
            ]
        }

    def _restore(self, s):
        for k, v in s.items():
            setattr(_databricks_auth, f"_{k}", v)
