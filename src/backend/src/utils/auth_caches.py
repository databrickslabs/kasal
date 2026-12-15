"""Short-lived auth caches: OBO identity validation and per-group PAT lookups.

Kept out of ``databricks_auth`` (which is over the file-size ceiling). The names
are re-exported from there, so ``databricks_auth`` callers are unchanged.
"""

import time
from typing import Dict, Optional, Tuple

# OBO token validation cache (PERF-006). The SCIM me() call only derives
# user_identity, which doesn't need revalidation on every LLM/embedding call —
# without this, each call paid a 100-500ms blocking round trip on the event loop.
# Keyed by SHA-256 of the user token; values are (user_identity, expires_at).
_OBO_VALIDATION_CACHE: Dict[str, Tuple[Optional[str], float]] = {}
_OBO_VALIDATION_TTL_SECONDS = 300.0
_OBO_VALIDATION_CACHE_MAX = 512


def _obo_cache_get(token_hash: str) -> Optional[Tuple[Optional[str]]]:
    """Return a 1-tuple with the cached identity (which may be None), or None on miss."""
    entry = _OBO_VALIDATION_CACHE.get(token_hash)
    if not entry:
        return None
    identity, expires_at = entry
    if time.time() >= expires_at:
        _OBO_VALIDATION_CACHE.pop(token_hash, None)
        return None
    return (identity,)


def _obo_cache_put(token_hash: str, identity: Optional[str]) -> None:
    if len(_OBO_VALIDATION_CACHE) >= _OBO_VALIDATION_CACHE_MAX:
        # Scan a copy: request, LLM and telemetry threads write the live dict.
        now, snapshot = time.time(), _OBO_VALIDATION_CACHE.copy()
        for key in [k for k, (_, exp) in snapshot.items() if exp <= now]:
            _OBO_VALIDATION_CACHE.pop(key, None)
        if len(_OBO_VALIDATION_CACHE) >= _OBO_VALIDATION_CACHE_MAX:
            _OBO_VALIDATION_CACHE.clear()
    expires_at = time.time() + _OBO_VALIDATION_TTL_SECONDS
    _OBO_VALIDATION_CACHE[token_hash] = (identity, expires_at)


# PAT lookup cache (PERF-005). Without it, every LLM completion paid a fresh
# DB session + up to 2 api_keys queries + a Fernet decrypt inside
# get_auth_context. Keyed by group_id; "no PAT configured" (None) is cached
# too, so groups relying on env/SPN auth skip the DB round trip as well.
# ApiKeysService mutations call invalidate_pat_cache() on any key change.
_PAT_TOKEN_CACHE: Dict[str, Tuple[Optional[str], float]] = {}
_PAT_TOKEN_TTL_SECONDS = 60.0


def _pat_cache_get(group_id: str) -> Optional[Tuple[Optional[str]]]:
    """Return a 1-tuple with the cached PAT (which may be None), or None on miss."""
    entry = _PAT_TOKEN_CACHE.get(group_id)
    if not entry:
        return None
    token, expires_at = entry
    if time.time() >= expires_at:
        _PAT_TOKEN_CACHE.pop(group_id, None)
        return None
    return (token,)


def _pat_cache_put(group_id: str, token: Optional[str]) -> None:
    _PAT_TOKEN_CACHE[group_id] = (token, time.time() + _PAT_TOKEN_TTL_SECONDS)


def invalidate_pat_cache(group_id: Optional[str] = None) -> None:
    """Drop cached PAT lookups — call after API key mutations."""
    if group_id is None:
        _PAT_TOKEN_CACHE.clear()
    else:
        _PAT_TOKEN_CACHE.pop(group_id, None)
