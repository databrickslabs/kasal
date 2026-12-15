"""The credential a spawned run signs in with once, on the loop that owns the database.

A crew or flow child is one run for one group. Its startup (``open_child_database``)
runs on the child's own event loop, which owns the shared SQLite connection, and
there it resolves the run's credential once. Every later ``get_auth_context`` in
that child returns this credential instead of repeating the PAT database lookup
from a tool's worker loop (see ``credential_renewal`` for why that lookup must not
run off the owning loop). A renewable credential (CLI profile, service principal)
still renews per use; a PAT is static.

Only a child process primes this. The server process serves many groups and keeps
the per-call lookup.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from src.utils.databricks_auth import AuthContext

logger = logging.getLogger(__name__)

PRIME_TIMEOUT_SECONDS = 60.0

_primed_group: Optional[str] = None
_primed_auth: Optional["AuthContext"] = None
_is_primed = False


async def prime_run_credential() -> bool:
    """Resolve this child's credential now, on the calling (owning) loop.

    Returns whether a credential was primed. A failure or a timeout leaves the
    process unprimed: lookups then go the normal way, as they did before.
    """
    global _primed_group, _primed_auth, _is_primed
    from src.utils.databricks_auth import get_auth_context
    from src.utils.user_context import UserContext

    group_context = UserContext.get_group_context()
    primary = (
        getattr(group_context, "primary_group_id", None) if group_context else None
    )
    try:
        auth = await asyncio.wait_for(get_auth_context(), PRIME_TIMEOUT_SECONDS)
    except Exception as error:  # noqa: BLE001 - priming is an optimisation
        logger.warning(
            "[AUTH] run credential not primed (%s); lookups stay per call",
            type(error).__name__,
        )
        return False
    _primed_group, _primed_auth, _is_primed = primary, auth, True
    return True


def primed_credential(group_id: Optional[str]) -> tuple[bool, Optional["AuthContext"]]:
    """``(True, credential)`` when this process primed a credential for ``group_id``.

    A caller naming a different group (or any group, when none was primed) is not
    served the primed credential: ``(False, None)``.
    """
    if not _is_primed:
        return False, None
    if group_id is not None and group_id != _primed_group:
        return False, None
    return True, _primed_auth


async def current_primed_credential(
    group_id: Optional[str],
) -> tuple[bool, Optional["AuthContext"]]:
    """``primed_credential`` with the bearer token asked for now.

    The primed token was current when the run started; a CLI profile or service
    principal token lasts about an hour, so a copy of it would expire. A renewable
    credential is renewed here, off the event loop (the SDK may make an HTTP call
    near expiry; no database is read). A failed renewal keeps the primed token, and
    the 401 that follows forces a fresh sign-in in the caller.
    """
    import copy

    from src.utils.credential_renewal import RenewalError, current_token

    is_primed, primed = primed_credential(group_id)
    if not is_primed or primed is None:
        return is_primed, None
    fresh = copy.copy(primed)
    if fresh.renew is not None:
        try:
            fresh.token = await asyncio.to_thread(current_token, fresh)
        except RenewalError as error:
            logger.warning("[AUTH] run credential renewal failed: %s", error)
    return True, fresh


def reset_run_credential() -> None:
    """Forget the primed credential (tests, and a process that changes group)."""
    global _primed_group, _primed_auth, _is_primed
    _primed_group, _primed_auth, _is_primed = None, None, False
