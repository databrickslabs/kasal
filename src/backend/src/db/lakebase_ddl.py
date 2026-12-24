"""Elevate a Lakebase connection to the shared owner role, and enable pgvector.

Two problems on a deployed Lakebase share ONE root cause and ONE fix:

1. **``must be owner of table``** — the app connects as its own service
   principal, but a table may have been created by a DIFFERENT principal (an
   earlier deploy, another of the apps sharing this instance). ``ALTER TABLE``
   is owner-only in PostgreSQL, and ``GRANT ALL`` does NOT include it — so a
   column migration (e.g. ``executionhistory.crew_id``) fails, and because it
   fails first it aborts the whole self-heal transaction.

2. **``CREATE EXTENSION vector`` denied** — ``vector`` is not a trusted
   extension, so installing pgvector needs a superuser too.

Problem 1 is solved structurally, not here: each installation builds in a
schema of its own and so owns every table it alters
(``db/installation_schema.py``). Nothing depends on what follows.

Where the platform allows it, ``SET ROLE databricks_superuser`` (best-effort)
before DDL still lets an installation heal tables in its schema that another
principal created, and install pgvector. It is NOT guaranteed: on Lakebase
Autoscaling membership grants read and write on data (``pg_read_all_data`` /
``pg_write_all_data``) but ``SET ROLE`` to it is refused ("permission denied to
set role") and membership does not confer ownership. On a plain BYO-Postgres
with no such role it is a no-op that logs and continues.
"""

import logging

from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncConnection

from src.utils.databricks_app import database_role

logger = logging.getLogger("src.services.databricks.lakebase.superuser")

#: The role every Lakebase identity (app SPNs + admins) is a member of. Acting
#: as it bypasses table-ownership checks and permits CREATE EXTENSION.
SUPERUSER_ROLE = "databricks_superuser"


# Why every statement here runs in its OWN SAVEPOINT: the callers pass a
# connection that is ALREADY inside a transaction (the self-heal session, or an
# ``engine.begin()`` block). On PostgreSQL a failed statement aborts the whole
# transaction, and catching the Python exception does NOT un-abort it — every
# later statement then dies with "current transaction is aborted". SET ROLE (bad
# role name) and CREATE EXTENSION (not superuser) are both allowed to fail, so
# each must roll back to a savepoint to leave the transaction usable. This is the
# exact mechanism that turned one "must be owner" into a total no-op before.


async def _run_isolated_async(
    conn: AsyncConnection, sql: str, ok_log: str, fail_log: str
) -> bool:
    try:
        nested = conn.begin_nested()
    except Exception:  # noqa: BLE001 — no savepoint support (test mock); run bare
        try:
            await conn.execute(text(sql))
            logger.info(ok_log)
            return True
        except Exception as exc:  # noqa: BLE001
            logger.info(f"{fail_log}: {exc}")
            return False
    try:
        async with nested:
            await conn.execute(text(sql))
        logger.info(ok_log)
        return True
    except Exception as exc:  # noqa: BLE001 — rolled back to the savepoint
        logger.info(f"{fail_log}: {exc}")
        return False


def _run_isolated_sync(conn: Connection, sql: str, ok_log: str, fail_log: str) -> bool:
    try:
        nested = conn.begin_nested()
    except Exception:  # noqa: BLE001
        try:
            conn.execute(text(sql))
            logger.info(ok_log)
            return True
        except Exception as exc:  # noqa: BLE001
            logger.info(f"{fail_log}: {exc}")
            return False
    try:
        with nested:
            conn.execute(text(sql))
        logger.info(ok_log)
        return True
    except Exception as exc:  # noqa: BLE001
        logger.info(f"{fail_log}: {exc}")
        return False


async def enter_superuser_async(conn: AsyncConnection) -> bool:
    """``SET ROLE databricks_superuser`` on an async connection. Best-effort.

    Returns True when the session is now acting as the shared owner role, False
    when the role does not exist / is not grantable (non-Lakebase Postgres),
    in which case the caller proceeds exactly as before.

    Skipped when the apps act as their own shared owner role
    (``KASAL_DB_ROLE``): leaving it would make objects owned by someone else.
    """
    if database_role():
        return False
    return await _run_isolated_async(
        conn,
        f'SET ROLE "{SUPERUSER_ROLE}"',
        f"Elevated Lakebase DDL session to role {SUPERUSER_ROLE}",
        f"Could not SET ROLE {SUPERUSER_ROLE} (continuing as connecting role)",
    )


def enter_superuser_sync(conn: Connection) -> bool:
    """``SET ROLE databricks_superuser`` on a sync connection. Best-effort.

    Skipped, like the async one, when the apps share an owner role."""
    if database_role():
        return False
    return _run_isolated_sync(
        conn,
        f'SET ROLE "{SUPERUSER_ROLE}"',
        f"Elevated Lakebase DDL session to role {SUPERUSER_ROLE}",
        f"Could not SET ROLE {SUPERUSER_ROLE} (continuing as connecting role)",
    )


async def enable_pgvector_async(conn: AsyncConnection) -> bool:
    """``CREATE EXTENSION IF NOT EXISTS vector``. Best-effort; requires superuser.

    Call AFTER :func:`enter_superuser_async`. Returns True when pgvector is
    available afterwards (created now or already present), False when it could
    not be installed — the caller then falls back to the vector-free schema path.
    """
    return await _run_isolated_async(
        conn,
        # In public, not the session's first schema (db/installation_schema.py).
        "CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public",
        "pgvector extension ensured (CREATE EXTENSION IF NOT EXISTS vector)",
        "Could not enable pgvector (embedding columns will be skipped)",
    )


def enable_pgvector_sync(conn: Connection) -> bool:
    """``CREATE EXTENSION IF NOT EXISTS vector`` on a sync connection. Best-effort."""
    return _run_isolated_sync(
        conn,
        # In public, not the session's first schema (db/installation_schema.py).
        "CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public",
        "pgvector extension ensured (CREATE EXTENSION IF NOT EXISTS vector)",
        "Could not enable pgvector (embedding columns will be skipped)",
    )
