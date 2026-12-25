"""How a Lakebase session tells one kind of error from another.

Pure predicates over an exception's class and message, kept apart from the
session factory that acts on them. The drivers (asyncpg, SQLAlchemy) and the
Databricks SDK share no exception types for these cases, so each check is
deliberately phrase- or name-based. ``db.lakebase_session`` re-exports every
name here, and callers import them from there.
"""

#: Ways a driver reports "the connection you are committing on is already gone".
#: Enabling/migrating Lakebase calls ``dispose_engines()`` to switch backends,
#: which closes connections underneath any CONCURRENT request still holding a
#: session — so its commit fails on something there is nothing left to commit.
#:
#: Matching only "no active connection" (SQLAlchemy's wording) missed asyncpg's,
#: and a polling client got a raw 500 during every backend switch:
#:
#:     InterfaceError: cannot call Transaction.commit():
#:                     the underlying connection is closed
_DISPOSED_CONNECTION_PHRASES = (
    "no active connection",
    "the underlying connection is closed",
    "connection is closed",
    "connection was closed",
    "connection already closed",
)

#: Exception classes that are a normal request outcome (an empty body → 422,
#: other 4xx), not a DB/session failure. Matched by NAME so the session layer
#: need not import FastAPI / pydantic.
_REQUEST_OUTCOME_CLASSES = (
    "RequestValidationError",
    "ValidationError",
    "HTTPException",
)

#: Words in a session error that suggest the injected token expired.
_AUTH_ERROR_WORDS = ("token", "authentication", "password")


def _is_disposed_connection_error(exc: Exception) -> bool:
    """Whether ``exc`` is the engine-disposed teardown race, not a real failure.

    Deliberately phrase-based: the drivers do not share an exception type for
    this, and asyncpg's ``InterfaceError`` also covers genuine protocol misuse
    that must NOT be swallowed. Used by ``db.loop_operations`` (dispose-and-retry)
    and the flow runner's soft-complete path.
    """
    message = str(exc).lower()
    return any(phrase in message for phrase in _DISPOSED_CONNECTION_PHRASES)


def _is_not_found(err: Exception) -> bool:
    """True when an SDK/connection error means the instance/project does not exist."""
    text = str(err).lower()
    return "not found" in text or "not_found" in text


def _is_request_outcome(exc: Exception) -> bool:
    """Whether ``exc`` is a request-shape error the global handler renders."""
    return any(
        klass.__name__ in _REQUEST_OUTCOME_CLASSES for klass in type(exc).__mro__
    )


def _looks_like_auth_error(exc: Exception) -> bool:
    """Whether ``exc`` may be fixed by refreshing the token and the engine."""
    err_str = str(exc).lower()
    return any(word in err_str for word in _AUTH_ERROR_WORDS)
