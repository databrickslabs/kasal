"""The OBO validation cache survives writes from other threads.

``_OBO_VALIDATION_CACHE`` is a module-level dict written from request tasks, LLM
worker threads and the usage-telemetry worker. When it is full,
``_obo_cache_put`` scans it for expired entries; scanning the live dict while
another thread inserts raised ``RuntimeError: dictionary changed size during
iteration`` out of ``get_auth_context``.

It is also what keeps the SCIM ``me()`` validation round trip to at most one per
token per TTL (``TestOboValidationCache``).
"""

import sys
import threading
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils import auth_caches
from src.utils import databricks_auth as auth
from src.utils.databricks_auth import _databricks_auth, get_auth_context


@pytest.fixture(autouse=True)
def _empty_cache():
    auth._OBO_VALIDATION_CACHE.clear()
    yield
    auth._OBO_VALIDATION_CACHE.clear()


class _AnotherThreadWritesDuringTheScan:
    """An expiry that, when the scan compares it, lets another thread put first.

    That is the interleaving a thread switch inside the scan produces, made
    deterministic: the other thread's ``_obo_cache_put`` runs to completion
    between two steps of this thread's iteration.
    """

    def __init__(self) -> None:
        self.fired = False

    def __le__(self, _now: float) -> bool:
        if not self.fired:
            self.fired = True
            other = threading.Thread(
                target=auth_caches._obo_cache_put, args=("from-another-thread", "b")
            )
            other.start()
            other.join()
        return False


def test_a_put_from_another_thread_during_the_scan_does_not_raise():
    future = time.time() + 300
    for i in range(auth._OBO_VALIDATION_CACHE_MAX - 1):
        auth._OBO_VALIDATION_CACHE[f"k{i}"] = (None, future)
    trap = _AnotherThreadWritesDuringTheScan()
    auth._OBO_VALIDATION_CACHE["trap"] = (None, trap)  # type: ignore[assignment]

    auth_caches._obo_cache_put("mine", "a@example.com")

    assert trap.fired
    assert auth_caches._obo_cache_get("mine") == ("a@example.com",)


def test_concurrent_puts_on_a_full_cache_do_not_raise():
    errors = []
    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)

    def hammer(worker: int) -> None:
        try:
            for i in range(3000):
                auth_caches._obo_cache_put(f"{worker}-{i}", None)
        except Exception as exc:  # noqa: BLE001 - the assertion reports it
            errors.append(exc)

    try:
        threads = [threading.Thread(target=hammer, args=(w,)) for w in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        sys.setswitchinterval(previous)

    assert errors == []


# ── OBO validation cache (PERF-006) ───────────────────────────────────


class TestOboValidationCache:
    """The SCIM me() round trip must run at most once per token per TTL,
    and never block the event loop (it runs via asyncio.to_thread)."""

    @pytest.fixture(autouse=True)
    def _clear_obo_cache(self):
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

    def _mock_client(self, user_name="u@example.com"):
        mock_user = MagicMock()
        mock_user.user_name = user_name
        mock_user.application_id = None
        client = MagicMock()
        client.current_user.me.return_value = mock_user
        return client

    @pytest.mark.asyncio
    async def test_second_call_same_token_skips_scim(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.obo_validation.WorkspaceClient",
                    return_value=self._mock_client(),
                ) as mock_wc,
            ):
                r1 = await get_auth_context(user_token="cache-tok-1")
                r2 = await get_auth_context(user_token="cache-tok-1")
            assert r1.user_identity == "u@example.com"
            assert r2.user_identity == "u@example.com"
            assert r2.auth_method == "obo"
            assert mock_wc.call_count == 1  # cached on second call
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_different_token_revalidates(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.obo_validation.WorkspaceClient",
                    return_value=self._mock_client(),
                ) as mock_wc,
            ):
                await get_auth_context(user_token="cache-tok-A")
                await get_auth_context(user_token="cache-tok-B")
            assert mock_wc.call_count == 2
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_expired_entry_revalidates(self):
        import hashlib as _hashlib

        from src.utils import databricks_auth as m

        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.obo_validation.WorkspaceClient",
                    return_value=self._mock_client(),
                ) as mock_wc,
            ):
                await get_auth_context(user_token="cache-tok-exp")
                th = _hashlib.sha256(b"cache-tok-exp").hexdigest()
                identity, _ = m._OBO_VALIDATION_CACHE[th]
                m._OBO_VALIDATION_CACHE[th] = (identity, 0.0)  # force expiry
                await get_auth_context(user_token="cache-tok-exp")
            assert mock_wc.call_count == 2
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_failed_validation_not_cached(self):
        from src.utils import databricks_auth as m

        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.obo_validation.WorkspaceClient",
                    side_effect=Exception("bad token"),
                ) as mock_wc,
                patch.dict("os.environ", {}, clear=False),
            ):
                # Both calls must attempt SCIM — failures are never cached
                await get_auth_context(user_token="cache-tok-bad", skip_db_auth=True)
                await get_auth_context(user_token="cache-tok-bad", skip_db_auth=True)
            assert mock_wc.call_count == 2
            assert m._OBO_VALIDATION_CACHE == {}
        finally:
            self._restore(s)

    def test_cache_put_prunes_expired_then_clears_at_cap(self):
        from src.utils import databricks_auth as m

        # Fill with expired entries up to the cap: put() prunes them
        for i in range(m._OBO_VALIDATION_CACHE_MAX):
            m._OBO_VALIDATION_CACHE[f"h{i}"] = (None, 0.0)
        auth_caches._obo_cache_put("fresh", "id@example.com")
        assert list(m._OBO_VALIDATION_CACHE) == ["fresh"]
        # Fill with live entries up to the cap: put() clears rather than grow unbounded
        import time as _time

        live = _time.time() + 1000
        for i in range(m._OBO_VALIDATION_CACHE_MAX):
            m._OBO_VALIDATION_CACHE[f"l{i}"] = (None, live)
        auth_caches._obo_cache_put("fresh2", "id2@example.com")
        assert list(m._OBO_VALIDATION_CACHE) == ["fresh2"]
