"""Step 3 of the auth chain: the PAT a teamspace stored in its API keys.

``get_auth_context`` (``utils/databricks_auth.py``) reaches this only when no
service principal is configured. The PAT is looked up under a group id only
(tenant isolation): the explicit ``group_id``, else the request's groups with the
primary one first. Each group's answer, a miss included, is cached
(``auth_caches``). The read itself is the registered auth store's
(``services/settings/auth_store.py``).
"""

import logging
from typing import List, Optional

from sqlalchemy.exc import SQLAlchemyError

from src.utils.auth_caches import _pat_cache_get, _pat_cache_put
from src.utils.auth_store import AuthStoreNotRegistered, auth_store

logger = logging.getLogger(__name__)

#: What a failed read through the store raises: SQLAlchemyError from the
#: database, OSError from the connection (a socket, or a Databricks credential
#: for Lakebase), RuntimeError from a session bound to another event loop. An
#: unregistered store (also a RuntimeError) is re-raised before this.
PAT_READ_ERRORS = (SQLAlchemyError, OSError, RuntimeError)


def _candidate_group_ids(group_id: Optional[str]) -> List[str]:
    """``[group_id]``, else the request's groups with the primary one first.

    A user can belong to several groups and have their PAT configured under ANY
    of them, so checking only the primary group silently misses it (the bug
    behind "No PAT found with group_id=<primary>").
    """
    if group_id:
        return [group_id]
    from src.utils.user_context import UserContext

    group_context = UserContext.get_group_context()
    if group_context is None:
        return []
    gids = getattr(group_context, "group_ids", None)
    candidates = list(gids) if isinstance(gids, (list, tuple)) else []
    primary = getattr(group_context, "primary_group_id", None)
    if primary:
        candidates = [primary] + [g for g in candidates if g != primary]
    logger.debug("[AUTH PAT] Candidate group_ids for PAT lookup: %s", candidates)
    return candidates


async def _first_stored_pat(candidate_group_ids: List[str]) -> Optional[str]:
    """The PAT of the first candidate group that has one, from the cache or the store."""
    for gid in candidate_group_ids:
        cached_pat = _pat_cache_get(gid)
        if cached_pat is not None:
            if cached_pat[0]:
                logger.debug("[AUTH PAT] ✓ PAT cache hit for group_id=%s", gid)
                return cached_pat[0]
            # Cached negative result for this group — try the next one.
            continue
        logger.debug(
            "[AUTH PAT] Attempting to load PAT from database with group_id=%s", gid
        )
        pat_token = await auth_store().pat_for_group(gid)
        _pat_cache_put(gid, pat_token)
        if pat_token:
            return pat_token
        logger.debug("[AUTH PAT] No PAT found in database with group_id=%s", gid)
    return None


async def database_pat(group_id: Optional[str]) -> Optional[str]:
    """The PAT stored for ``group_id`` or the request's groups; None when there is none.

    A failed read is logged and reads as no PAT; an UNREGISTERED store raises
    instead (fail-closed).
    """
    logger.debug(
        "[AUTH] Priority 2: Attempting PAT authentication from API Keys Service"
    )
    candidate_group_ids = _candidate_group_ids(group_id)
    if not candidate_group_ids:
        logger.debug(
            "[AUTH] Priority 2: No group_id available for PAT lookup (neither passed nor from UserContext)"
        )
        return None
    try:
        return await _first_stored_pat(candidate_group_ids)
    except AuthStoreNotRegistered:
        raise
    except PAT_READ_ERRORS as e:
        logger.warning("[AUTH PAT] Error during PAT lookup: %s", e)
        return None
