"""Sessions for reads the Databricks auth chain makes about itself.

The auth chain (``utils.databricks_auth``) reads the workspace configuration, a
group's PAT and group memberships. It cannot route those reads through
``routed_scoped_session`` without closing a loop (see ``utils.auth_resolution``),
so it reads through ``auth_scoped_session``, which:

- uses the database ROUTER when it is safe, so a runtime ``/lakebase/enable`` is
  picked up (a split there made a configured Perplexity key read as absent);
- uses the raw factory when auth is ALREADY being resolved, where the router
  would recurse, and which wants the local database anyway: the Lakebase config
  row itself lives there.

``run_auth_read`` is the form services use: they hand over the work and never open
a session themselves, so ``services/CLAUDE.md`` ("a service never opens a
session") holds. The imports of the session helpers are deliberately inside the
functions, so tests can patch them where they are used.
"""

import contextlib
from typing import AsyncIterator, Awaitable, Callable, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from src.utils.auth_resolution import _RESOLVING_AUTH

_T = TypeVar("_T")


@contextlib.asynccontextmanager
async def auth_scoped_session() -> AsyncIterator[AsyncSession]:
    """A session for a read made from inside the auth path (see the module docstring).

    NOTE: ``db.session.routed_scoped_session`` performs the same three-branch logic,
    but it reuses the REQUEST's session, which is a behaviour change on the auth
    path. This helper therefore stays separate.
    """
    if _RESOLVING_AUTH.get():
        from src.db.session import async_session_factory

        async with async_session_factory() as session:
            yield session
        return

    from src.db.database_router import get_smart_db_session

    token = _RESOLVING_AUTH.set(True)
    try:
        # Not `async for ...: yield; break` — see routed_scoped_session.
        async with contextlib.asynccontextmanager(get_smart_db_session)() as session:
            yield session
    finally:
        _RESOLVING_AUTH.reset(token)


async def run_auth_read(work: Callable[[AsyncSession], Awaitable[_T]]) -> _T:
    """Run ``work(session)`` on an auth-scoped session and return its result.

    ``work`` should return plain values rather than ORM objects, since the session
    closes when this returns.
    """
    async with auth_scoped_session() as session:
        return await work(session)
