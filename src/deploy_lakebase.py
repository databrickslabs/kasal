"""Prepare the app's Lakebase database during ``deploy.py``.

At runtime Kasal needs only the app's ``postgres`` resource ("Can connect and
create"): it creates its own schema and tables. Three things it cannot do for
itself, and that otherwise stop startup with a permission error:

- create the database when the branch does not have it yet;
- install pgvector, which is not a trusted extension;
- recover when its service principal has no Postgres role, or lacks CONNECT /
  CREATE on the database or USAGE on the schema pgvector lives in.

The deployer (normally the Lakebase project owner) does those here. Every step
is idempotent and grants only what Kasal's startup checks for. A database the
deploy creates is owned by the DEPLOYER's role, not the app's: an app's
service principal changes when the app is recreated, and objects owned by an
orphaned principal can no longer be altered.
"""

import logging
import re
import shutil
import socket
import ssl
import subprocess
from dataclasses import dataclass
from typing import Any, Callable, Optional

from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import AlreadyExists, NotFound, ResourceAlreadyExists
from databricks.sdk.service.postgres import (
    Database,
    DatabaseDatabaseSpec,
    EndpointType,
    Role,
    RoleIdentityType,
    RoleMembershipRole,
    RoleRoleSpec,
)

logger = logging.getLogger("deploy")

SETTINGS = {
    "create_database": False,
    "grant_app_access": True,
    "app_superuser": False,
    "shared": True,  # share one schema with the other apps (deploy_shared_owner)
}
SUPERUSER = RoleMembershipRole.DATABRICKS_SUPERUSER
PGVECTOR_SCHEMA = "public"
_DATABASE_PATH = re.compile(r"(projects/[^/]+/branches/[^/]+)/databases/([^/]+)")
_DATABASE_ID = re.compile(r"[a-z0-9][a-z0-9-]{2,61}[a-z0-9]")  # RFC 1123, 4-63
_IPV4 = re.compile(r"\d+\.\d+\.\d+\.\d+")


@dataclass
class LakebasePlan:
    resource: str  # the app resource key, e.g. "postgres"
    branch: str  # projects/<project>/branches/<branch>
    database: str  # projects/<project>/branches/<branch>/databases/<id>
    exists: bool
    settings: dict
    user_name: str = ""  # the deployer, when a step needs to act as them
    deployer: Any = None  # the deployer's Role on the branch

    @property
    def database_id(self) -> str:
        return self.database.rsplit("/", 1)[-1]


def lakebase_settings(raw: Optional[dict]) -> dict:
    """Validate the config's ``lakebase:`` section and fill in defaults."""
    raw = dict(raw or {})
    unknown = set(raw) - set(SETTINGS)
    if unknown:
        raise ValueError(f"Unsupported lakebase keys {sorted(unknown)}; allowed: {list(SETTINGS)}")
    for key, value in raw.items():
        if not isinstance(value, bool):
            raise ValueError(f"lakebase.{key} must be true or false")
    settings = {**SETTINGS, **raw}
    if not settings["grant_app_access"]:
        if raw.get("shared"):
            raise ValueError("lakebase.shared needs lakebase.grant_app_access: true")
        settings["shared"] = False  # the default; nothing is granted to share
    return settings


def _role_named(client, branch: str, postgres_role: str):
    for role in client.postgres.list_roles(parent=branch):
        if role.status and role.status.postgres_role == postgres_role:
            return role
    return None


def plan_lakebase(client, app, resource_key, settings) -> Optional[LakebasePlan]:
    """Read-only: find the app's Lakebase database and check it can be prepared."""
    item = next(
        (r for r in app.resources or [] if r.name == resource_key and r.postgres), None
    )
    if item is None:
        return None
    match = _DATABASE_PATH.fullmatch(item.postgres.database or "")
    if not match or match.group(1) != item.postgres.branch:
        raise ValueError(
            f"Resource '{resource_key}': database must be "
            f"{item.postgres.branch}/databases/<id>, got {item.postgres.database!r}"
        )
    try:
        client.postgres.get_database(name=item.postgres.database)
        exists = True
    except NotFound:
        exists = False
    plan = LakebasePlan(
        resource_key, item.postgres.branch, item.postgres.database, exists, settings
    )
    if not exists and not settings["create_database"]:
        raise ValueError(
            f"Lakebase database {plan.database} does not exist. Create it, or set "
            "lakebase.create_database: true in the deploy config."
        )
    if not exists and not _DATABASE_ID.fullmatch(plan.database_id):
        raise ValueError(
            f"Cannot create database '{plan.database_id}': use 4-63 lowercase "
            "letters, digits and hyphens."
        )
    if not exists or settings["grant_app_access"]:
        plan.user_name = client.current_user.me().user_name
        plan.deployer = _role_named(client, plan.branch, plan.user_name)
        if plan.deployer is None:
            raise ValueError(
                f"{plan.user_name} has no Postgres role on {plan.branch}, so the deploy "
                "cannot create the database or grant the app access. Ask the "
                "Lakebase project owner to add you, or set lakebase.create_database "
                "and lakebase.grant_app_access to false."
            )
    return plan


def describe(plan: LakebasePlan) -> str:
    steps = ["exists" if plan.exists else "will be created (owner: you)"]
    if plan.settings["grant_app_access"]:
        steps.append("app role + CONNECT/CREATE + pgvector will be ensured")
        if plan.settings["app_superuser"]:
            steps.append("app role joins databricks_superuser")
        if plan.settings["shared"]:
            from deploy_shared_owner import OWNER_ROLE, SHARED_SCHEMA

            steps.append(f"shared schema {SHARED_SCHEMA}, apps act as role {OWNER_ROLE}")
    return f"Lakebase {plan.database}: " + "; ".join(steps)


def ensure_database(client, plan: LakebasePlan) -> None:
    """Create the database, owned by the deployer, if the branch lacks it.

    Runs BEFORE the app is created or updated, so the app's resource can point
    at the database.
    """
    if plan.exists:
        return
    logger.info(f"Creating Lakebase database {plan.database}")
    client.postgres.create_database(
        parent=plan.branch,
        database=Database(spec=DatabaseDatabaseSpec(role=plan.deployer.name)),
        database_id=plan.database_id,
    ).wait()
    plan.exists = True


def _socket(host: str, port: int = 5432, timeout: float = 30) -> socket.socket:
    """Connect to ``host``, resolving it with ``dig`` when Python cannot.

    Python's resolver fails on some long Lakebase hostnames on macOS. The
    hostname still goes to TLS as the SNI name, which Lakebase routes by.
    """
    try:
        return socket.create_connection((host, port), timeout)
    except socket.gaierror:
        dig = shutil.which("dig")  # without dig there is no fallback: the error stands
        out = (
            subprocess.run(
                [dig, "+short", host], capture_output=True, text=True, check=False
            ).stdout.split()
            if dig
            else []
        )
        addresses = [line for line in out if _IPV4.fullmatch(line)]
        if not addresses:
            raise
        return socket.create_connection((addresses[0], port), timeout)


def connect(client, plan: LakebasePlan, database_name: str, user_name: str):
    """A pg8000 connection to the branch's read-write endpoint, as the deployer."""
    import pg8000.native

    endpoint = next(
        (
            ep
            for ep in client.postgres.list_endpoints(parent=plan.branch)
            if ep.status
            and ep.status.endpoint_type == EndpointType.ENDPOINT_TYPE_READ_WRITE
            and ep.status.hosts
            and ep.status.hosts.host
        ),
        None,
    )
    if endpoint is None:
        raise ValueError(f"No read-write endpoint with a host on {plan.branch}")
    host = endpoint.status.hosts.host
    token = client.postgres.generate_database_credential(endpoint=endpoint.name).token
    return pg8000.native.Connection(
        user=user_name,
        host=host,
        database=database_name,
        password=token,
        sock=_socket(host),
        ssl_context=ssl.create_default_context(),
    )


def _has(conn, check: str, *args: str) -> bool:
    placeholders = ", ".join(f":a{i}" for i in range(len(args)))
    rows = conn.run(f"SELECT {check}({placeholders})", **{f"a{i}": a for i, a in enumerate(args)})
    return bool(rows[0][0])


def _message(exc) -> str:
    detail = exc.args[0] if exc.args else exc
    return detail.get("M", str(detail)) if isinstance(detail, dict) else str(detail)


def _grant(conn, statement: str, owner_query: str, **params) -> None:
    """Run a GRANT; when this role may not, stop with who must run it instead.

    Startup fails without the privilege, so deploying anyway would only trade
    this message for a slower, vaguer one in the app logs.
    """
    from pg8000.native import DatabaseError

    try:
        conn.run(statement)
    except DatabaseError as exc:
        owner = conn.run(owner_query, **params)[0][0]
        raise ValueError(
            f"Could not run `{statement}` ({_message(exc)}). Your Postgres role may "
            f"not grant it. Have the owner ({owner}), or a member of "
            f"databricks_superuser, run it once, then deploy again."
        ) from exc


def grant_sql(conn, database_name: str, app_role: str) -> None:
    """Grant the app's role what Kasal's startup checks for, and nothing more."""
    from pg8000.native import DatabaseError, identifier

    role = identifier(app_role)
    for privilege in ("CONNECT", "CREATE"):
        if not _has(conn, "has_database_privilege", app_role, database_name, privilege):
            _grant(
                conn,
                f"GRANT {privilege} ON DATABASE {identifier(database_name)} TO {role}",
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = :d",
                d=database_name,
            )
            logger.info(f"Granted {privilege} on database {database_name} to {app_role}")

    rows = conn.run(
        "SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname = 'vector'"
    )
    home = rows[0][0] if rows else None
    if home is None:
        statement = f"CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA {PGVECTOR_SCHEMA}"
        try:
            conn.run(statement)
        except DatabaseError as exc:
            logger.warning(
                f"Could not install pgvector ({_message(exc)}). The app stops at startup until "
                f"a superuser runs: {statement};"
            )
            return
        home = PGVECTOR_SCHEMA
        logger.info(f"Installed pgvector in schema {home}")
    if not _has(conn, "has_schema_privilege", app_role, home, "USAGE"):
        _grant(
            conn,
            f"GRANT USAGE ON SCHEMA {identifier(home)} TO {role}",
            "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s",
            s=home,
        )
        logger.info(f"Granted USAGE on schema {home} (pgvector) to {app_role}")


def ensure_app_role(client, plan: LakebasePlan, app_role: str) -> None:
    """Make sure the app's service principal has a Postgres role on the branch.

    With ``lakebase.app_superuser`` the role also joins databricks_superuser,
    through the Lakebase API rather than SQL, so it works where no SQL grant
    can: e.g. when the database and pgvector's schema belong to a principal
    that no longer exists. Membership gives read and write on ALL data in the
    branch, which is why it is opt-in. It is never removed here.
    """
    superuser = plan.settings["app_superuser"]
    role = _role_named(client, plan.branch, app_role)
    if role is None:
        logger.info(f"Creating Postgres role for the app service principal {app_role}")
        spec = RoleRoleSpec(
            identity_type=RoleIdentityType.SERVICE_PRINCIPAL,
            membership_roles=[SUPERUSER] if superuser else None,
        )
        try:
            client.postgres.create_role(
                parent=plan.branch, role=Role(spec=spec), role_id=app_role
            ).wait()
            return
        except (AlreadyExists, ResourceAlreadyExists):
            # The platform created it from the app resource meanwhile.
            role = _role_named(client, plan.branch, app_role)
    if not superuser or role is None:
        return
    memberships = list(getattr(role.status, "membership_roles", None) or [])
    if SUPERUSER in memberships:
        return
    logger.info(f"Adding app role {app_role} to databricks_superuser (lakebase.app_superuser)")
    client.postgres.update_role(
        name=role.name,
        role=Role(name=role.name, spec=RoleRoleSpec(membership_roles=[*memberships, SUPERUSER])),
        update_mask=FieldMask(field_mask=["spec.membership_roles"]),
    ).wait()


def grant_app_access(
    client, plan: LakebasePlan, app_role: str, connect_fn: Callable = connect
) -> None:
    """Give the app's service principal its Postgres role and privileges.

    Runs AFTER the app is created or updated, when its service principal
    exists. The platform normally creates the role when the resource is
    attached; this covers an attach that did not.
    """
    if not plan.settings["grant_app_access"]:
        return
    ensure_app_role(client, plan, app_role)
    database_name = client.postgres.get_database(name=plan.database).status.postgres_database
    if plan.settings["shared"]:
        from deploy_shared_owner import ensure_owner_role

        ensure_owner_role(client, plan, database_name, connect_fn)
    conn = connect_fn(client, plan, database_name, plan.user_name)
    try:
        grant_sql(conn, database_name, app_role)
        if plan.settings["shared"]:
            from deploy_shared_owner import share_with_app

            share_with_app(conn, app_role)
    finally:
        conn.close()
