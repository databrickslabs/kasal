"""Which event loop may use the shared SQLite connection.

Why this exists
---------------
A file-backed SQLite engine runs on ONE aiosqlite connection (``StaticPool``,
see ``src/db/session.py``). SQLAlchemy's async adapter serialises every statement
on that connection with an ``asyncio.Lock``. An ``asyncio.Lock`` binds to the
first event loop that has to WAIT on it, and any other loop that later waits on
the same lock fails with ``RuntimeError: <asyncio.locks.Lock ...> is bound to a
different event loop``. When the failing caller is a worker thread, the run can
also stall forever at 0 % CPU.

Kasal has several loops that touch the database: the FastAPI loop, the crew and
flow child's loop, and a fresh ``asyncio.run`` / ``create_and_run_loop`` loop in
nearly every worker thread (the OTel span exporter, run status writers, tool
bridges). So the shared connection is only safe on ONE loop, the owner.

The rule
--------
* The owner is registered at startup (``register_db_owner_loop``): the FastAPI
  lifespan, and the crew/flow child's ``open_child_database``. If nothing
  registered one, the first live loop that opens a session claims it.
* A session created on the owner uses the shared connection, as before.
* A session created on any OTHER loop takes a PRIVATE connection instead (the
  NullPool engine ``get_isolated_db_session`` already uses). WAL plus
  ``busy_timeout`` serialise the writes across connections.
* ``:memory:`` SQLite (unit tests) and PostgreSQL/Lakebase are not affected: a
  private ``:memory:`` connection would be a different, empty database, and the
  Postgres pool is per checkout already.
* Under pytest, a foreign-loop session raises unless the test opts in with
  :func:`allow_foreign_loop_sessions`. That makes a new cross-loop caller fail in
  CI instead of hanging in production.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import sys
import threading
from contextlib import contextmanager
from typing import Iterator, Optional

logger = logging.getLogger(__name__)

_owner_loop: Optional[asyncio.AbstractEventLoop] = None
_owner_lock = threading.Lock()
_routing_logged = False

_foreign_sessions_allowed: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_foreign_sessions_allowed", default=False
)


def register_db_owner_loop(loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
    """Declare ``loop`` (default: the running loop) as the owner of the shared
    SQLite connection. Call it from the loop that will run the process's
    database work. Registering again replaces the owner."""
    global _owner_loop
    target = loop if loop is not None else asyncio.get_running_loop()
    with _owner_lock:
        _owner_loop = target
    logger.info("[SQLITE] DB owner loop registered: %s", id(target))


def db_owner_loop() -> Optional[asyncio.AbstractEventLoop]:
    """The registered owner loop, or None before one is registered."""
    return _owner_loop


def reset_db_owner_loop() -> None:
    """Forget the owner. Test hook: the next session-opening loop claims it."""
    global _owner_loop, _routing_logged
    with _owner_lock:
        _owner_loop = None
    _routing_logged = False


@contextmanager
def allow_foreign_loop_sessions() -> Iterator[None]:
    """Permit foreign-loop sessions in the current context (tests only).

    Thread bodies must enter it themselves: a new thread starts with an empty
    context, so a value set on the test thread does not reach them."""
    token = _foreign_sessions_allowed.set(True)
    try:
        yield
    finally:
        _foreign_sessions_allowed.reset(token)


def _under_pytest() -> bool:
    # sys.modules, not os.environ: the env-read ratchet keeps environ reads in config.
    return "pytest" in sys.modules


def shared_connection_applies(database_uri: str) -> bool:
    """Whether ``database_uri`` is a file-backed SQLite database. Only that
    engine has the shared single connection this module guards."""
    uri = str(database_uri)
    if not uri.startswith("sqlite"):
        return False
    return ":memory:" not in uri and "mode=memory" not in uri


def needs_private_connection(database_uri: str) -> bool:
    """Decide whether a session opened NOW must take a private connection.

    Returns True when the current running loop is not the owner. A call with no
    running loop returns False: there is no loop to protect.

    Raises ``RuntimeError`` under pytest when the call is foreign and the test
    has not opted in. Production routes and logs once per process."""
    global _routing_logged, _owner_loop
    if not shared_connection_applies(database_uri):
        return False
    try:
        current = asyncio.get_running_loop()
    except RuntimeError:
        return False
    with _owner_lock:
        if _owner_loop is None:
            _owner_loop = current
            return False
        if current is _owner_loop:
            return False
    if _under_pytest() and not _foreign_sessions_allowed.get():
        raise RuntimeError(
            "A session on the shared SQLite connection was requested from a loop "
            "that does not own it. The shared aiosqlite connection's asyncio.Lock "
            "binds to one loop, so this would fail or hang. Run the work on the "
            "owner loop, or give the test allow_foreign_loop_sessions()."
        )
    if not _routing_logged:
        _routing_logged = True
        logger.info(
            "[SQLITE] session requested from a non-owner event loop; routing it to "
            "a private connection (logged once per process)"
        )
    return True
