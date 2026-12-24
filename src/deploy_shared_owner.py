"""The shared owner role, for apps that share ONE schema (deploy side).

The app side is ``src/backend/src/db/installation_schema.py``: when the role
exists and the app's role may SET ROLE to it, every connection acts as it, so
every object has one owner that all the apps can alter, and none is owned by
an app's service principal that a re-created app would leave orphaned.

Here the deployer makes that true, once per database and once per app:
the role exists, owns the shared schema, may use pgvector, and the app's role
is a member WITH SET. Every step is idempotent. The names must equal the app's
defaults (``utils/databricks_app.py``); a unit test checks they do.
"""

import logging
from typing import Callable

from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.service.postgres import Role, RoleAttributes, RoleRoleSpec

from deploy_lakebase_common import LakebasePlan, _grant, _has

logger = logging.getLogger("deploy")

OWNER_ROLE = "kasal_owner"
SHARED_SCHEMA = "kasal_shared"


def _one(conn, sql: str, **params):
    rows = conn.run(sql, **params)
    return rows[0][0] if rows else None


def _set_createrole(client, deployer, value: bool) -> None:
    client.postgres.update_role(
        name=deployer.name,
        role=Role(
            name=deployer.name,
            spec=RoleRoleSpec(attributes=RoleAttributes(createrole=value)),
        ),
        update_mask=FieldMask(field_mask=["spec.attributes.createrole"]),
    ).wait()


def ensure_owner_role(
    client, plan: LakebasePlan, database_name: str, connect_fn: Callable
) -> None:
    """Create the NOLOGIN owner role if this database's cluster lacks it.

    CREATE ROLE needs CREATEROLE. A deployer without it gets it through the
    Lakebase API for this one statement, and loses it again straight after.
    Creating the role makes the deployer its administrator (PostgreSQL 16+),
    which is all later deploys need to add app roles to it.
    """
    from pg8000.native import DatabaseError, identifier

    statement = f"CREATE ROLE {identifier(OWNER_ROLE)} NOLOGIN"
    conn = connect_fn(client, plan, database_name, plan.user_name)
    try:
        if _one(conn, "SELECT 1 FROM pg_roles WHERE rolname = :r", r=OWNER_ROLE):
            return
        try:
            conn.run(statement)
            logger.info(f"Created role {OWNER_ROLE}")
            return
        except DatabaseError:
            pass  # no CREATEROLE: grant it for one statement, below
    finally:
        conn.close()
    logger.info(f"Turning CREATEROLE on for your Postgres role to create {OWNER_ROLE}")
    _set_createrole(client, plan.deployer, True)
    try:
        conn = connect_fn(client, plan, database_name, plan.user_name)
        try:
            conn.run(statement)
        finally:
            conn.close()
    finally:
        _set_createrole(client, plan.deployer, False)
        logger.info("Turned CREATEROLE off again")
    logger.info(f"Created role {OWNER_ROLE}")


def _create_shared_schema(conn) -> None:
    """Create the shared schema, owned by the role.

    The deployer needs to be able to SET ROLE to the owner. A deployer with
    CREATE on the database creates it ``AUTHORIZATION`` the role. A Lakebase
    database owner usually has no CREATE of its own (the platform strips it from
    the owner's ACL entry) but, as owner, may still GRANT it: the role gets it
    and creates the schema itself.
    """
    from pg8000.native import identifier

    owner, schema = identifier(OWNER_ROLE), identifier(SHARED_SCHEMA)
    if not _has(conn, "pg_has_role", OWNER_ROLE, "SET"):
        conn.run(f"GRANT {owner} TO CURRENT_USER WITH INHERIT TRUE, SET TRUE")
    database = _one(conn, "SELECT current_database()")
    if _has(conn, "has_database_privilege", database, "CREATE"):
        conn.run(f"CREATE SCHEMA {schema} AUTHORIZATION {owner}")
    else:
        if not _has(conn, "has_database_privilege", OWNER_ROLE, database, "CREATE"):
            _grant(
                conn,
                f"GRANT CREATE ON DATABASE {identifier(database)} TO {owner}",
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = :d",
                d=database,
            )
            logger.info(f"Granted CREATE on database {database} to {OWNER_ROLE}")
        conn.run(f"SET ROLE {owner}")
        try:
            conn.run(f"CREATE SCHEMA {schema}")
        finally:
            conn.run("RESET ROLE")
    logger.info(f"Created schema {SHARED_SCHEMA}, owned by {OWNER_ROLE}")


def share_with_app(conn, app_role: str) -> None:
    """Shared schema, pgvector and the app's membership, as the role's administrator."""
    from pg8000.native import identifier

    owner = identifier(OWNER_ROLE)
    if not _one(
        conn,
        "SELECT pg_has_role(current_user, :r, 'MEMBER WITH ADMIN OPTION')",
        r=OWNER_ROLE,
    ):
        raise ValueError(
            f"Your Postgres role does not administer {OWNER_ROLE}, so the deploy "
            f"cannot add apps to it. Have an administrator of {OWNER_ROLE} run: "
            f"GRANT {OWNER_ROLE} TO CURRENT_USER WITH ADMIN OPTION; (as you), or "
            f'GRANT {OWNER_ROLE} TO "{app_role}" WITH INHERIT TRUE, SET TRUE;'
        )
    schema_owner = _one(
        conn,
        "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s",
        s=SHARED_SCHEMA,
    )
    if schema_owner is None:
        _create_shared_schema(conn)
    elif schema_owner != OWNER_ROLE:
        logger.warning(
            f"Schema {SHARED_SCHEMA} belongs to role {schema_owner}, not {OWNER_ROLE}: "
            f"an app created it before {OWNER_ROLE} existed. That app hands it to "
            f"{OWNER_ROLE} when it next starts as a member; until then the other apps "
            f"cannot change its tables. If its app was deleted, have the project "
            f"owner reassign that role's objects to {OWNER_ROLE}."
        )
    home = _one(
        conn,
        "SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname = 'vector'",
    )
    if home and not _has(conn, "has_schema_privilege", OWNER_ROLE, home, "USAGE"):
        _grant(
            conn,
            f"GRANT USAGE ON SCHEMA {identifier(home)} TO {owner}",
            "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s",
            s=home,
        )
        logger.info(f"Granted USAGE on schema {home} (pgvector) to {OWNER_ROLE}")
    if not _has(conn, "pg_has_role", app_role, OWNER_ROLE, "SET"):
        conn.run(f"GRANT {owner} TO {identifier(app_role)} WITH INHERIT TRUE, SET TRUE")
        logger.info(f"Made the app role {app_role} a member of {OWNER_ROLE}")
