"""The "resolving auth" guard, shared by ``utils`` and ``db`` (a leaf: imports nothing from ``src``).

True while this task is already resolving auth, so a DB read made from INSIDE
the auth path must not go back through the database router.

The router cannot be used here: reaching Lakebase requires a credential, so
``get_smart_db_session()`` calls ``get_auth_context()`` to get one. Routing auth's
own reads through it therefore closes a loop —
``get_auth_context → get_smart_db_session → get_auth_context`` — which the
deployed app hit as::

    [AUTH PAT] Error during PAT lookup: maximum recursion depth exceeded

repeated thousands of times, taking every LLM call with it.

A ContextVar, not a module flag: concurrent requests each resolve auth on their
own task, and a shared bool would let one request's lookup silently disable
routing for another's. ``db.auth_session`` sets it; ``db.session`` and
``db.database_router`` read it.
"""

import contextvars

_RESOLVING_AUTH: "contextvars.ContextVar[bool]" = contextvars.ContextVar(
    "kasal_resolving_auth", default=False
)
