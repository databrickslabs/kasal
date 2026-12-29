"""Databricks Apps installation defaults, independent of tenant configuration.

Ambient SDK credentials (and the dev entrypoint's synthetic app name) are not
evidence that Kasal is hosted. Resource bindings only apply inside the platform.
"""

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Mapping, Optional


@dataclass(frozen=True)
class DatabricksAppInstallation:
    hosted: bool
    host: str = ""
    app_name: str = ""
    workspace_id: str = ""
    warehouse_id: str = ""
    output_volume: str = ""
    default_model: str = ""

    @classmethod
    def from_env(
        cls, env: Optional[Mapping[str, str]] = None
    ) -> "DatabricksAppInstallation":
        env = os.environ if env is None else env

        def value(key: str) -> str:
            return (env.get(key) or "").strip()

        hosted = value("KASAL_DEPLOYMENT_MODE").lower() != "local" and all(
            value(key)
            for key in (
                "DATABRICKS_APP_NAME",
                "DATABRICKS_APP_PORT",
                "DATABRICKS_WORKSPACE_ID",
                "DATABRICKS_HOST",
            )
        )
        if not hosted:
            return cls(hosted=False)
        return cls(
            hosted=True,
            host=value("DATABRICKS_HOST").rstrip("/"),
            app_name=value("DATABRICKS_APP_NAME"),
            workspace_id=value("DATABRICKS_WORKSPACE_ID"),
            warehouse_id=value("KASAL_SQL_WAREHOUSE_ID"),
            output_volume=value("KASAL_OUTPUT_VOLUME"),
            default_model=value("KASAL_DEFAULT_MODEL"),
        )

    def experiment_name(self, group_id: str) -> str:
        """Stable personal/teamspace destination across installation resource changes."""
        if not self.hosted or not group_id:
            raise ValueError("A hosted installation and teamspace are required")
        installation = hashlib.sha256(
            f"{self.workspace_id}:{self.app_name}".encode()
        ).hexdigest()[:16]
        tenant = hashlib.sha256(group_id.encode()).hexdigest()[:24]
        return f"/Shared/kasal-{installation}-{tenant}-traces-uc"

    def output_path(self, group_id: str) -> str:
        if not group_id or not self.output_volume.startswith("/Volumes/"):
            raise ValueError("Output storage requires an assigned volume and teamspace")
        scope = hashlib.sha256(
            f"{self.workspace_id}:{self.app_name}:{group_id}".encode()
        ).hexdigest()[:32]
        return f"{self.output_volume.rstrip('/')}/kasal/{scope}"


def is_databricks_app() -> bool:
    return DatabricksAppInstallation.from_env().hosted


def export_workspace_host(url: str) -> bool:
    """Put ``url`` in DATABRICKS_HOST unless something already set it.

    The SDK, MLflow and the embedder read the workspace from DATABRICKS_HOST.
    Inside Databricks Apps the platform injects it, and that value wins; a run
    subprocess elsewhere exports its workspace so those readers agree with the
    auth chain. Returns whether it wrote the variable.
    """
    if "DATABRICKS_HOST" in os.environ:
        return False
    os.environ["DATABRICKS_HOST"] = url
    return True


def on_databricks_apps() -> bool:
    """Running on the Databricks Apps platform, for SAFETY decisions.

    Broader than :func:`is_databricks_app` (which also needs the workspace id
    and port for installation-scoped defaults): the platform's own
    ``DATABRICKS_APP_NAME`` alone is enough to refuse development behaviour,
    so a partial environment fails closed.
    """
    return bool(os.getenv("DATABRICKS_APP_NAME", "").strip()) or is_databricks_app()


def is_production() -> bool:
    """Whether Kasal must behave as production.

    DERIVED inside Databricks Apps, never configured: there Kasal is production
    whatever ``ENVIRONMENT`` says (the platform sets ``DATABRICKS_APP_NAME``;
    ``ENVIRONMENT`` is not in app.yaml, and its "development" default used to
    put every deployment in local-dev mode). Outside Apps,
    ``ENVIRONMENT=production``/``prod`` opts in.
    """
    if on_databricks_apps():
        return True
    return os.getenv("ENVIRONMENT", "").strip().lower() in ("production", "prod")


def is_local_dev() -> bool:
    """A developer's machine: never inside Apps, and ENVIRONMENT (default
    ``development``) is development/dev/local."""
    if is_production():
        return False
    return os.getenv("ENVIRONMENT", "development").strip().lower() in (
        "development",
        "dev",
        "local",
    )


def local_dev_auth_requested() -> bool:
    """Whether the launcher asked for the development identity (``LOCAL_DEV_AUTH``).

    ``run.sh`` sets it for a local run. It is only a request: production refuses
    it (``core/local_dev_auth.py``).
    """
    explicit = os.getenv("LOCAL_DEV_AUTH", "").strip().lower()
    return explicit in ("1", "true", "yes", "on")


def lakebase_resource_required() -> bool:
    """Whether ``app.yaml`` makes the Lakebase resource mandatory
    (``KASAL_REQUIRE_LAKEBASE_RESOURCE="true"``), so startup fails without it."""
    return os.getenv("KASAL_REQUIRE_LAKEBASE_RESOURCE") == "true"


def service_principal_env() -> tuple[Optional[str], Optional[str], Optional[str]]:
    """The app service principal's ``(client_id, client_secret, host)``.

    The Apps platform injects ``DATABRICKS_CLIENT_ID``/``_SECRET``/``_HOST``;
    any of them may be absent (local dev), so each is returned as read.
    """
    return (
        os.getenv("DATABRICKS_CLIENT_ID"),
        os.getenv("DATABRICKS_CLIENT_SECRET"),
        os.getenv("DATABRICKS_HOST"),
    )


def lakebase_resource_name() -> str:
    """The Lakebase endpoint the app's resource binding names, or ``""``.

    ``KASAL_LAKEBASE_RESOURCE`` is injected from the app.yaml resource; it is a
    platform fact, so it is read here and nowhere else.
    """
    return os.getenv("KASAL_LAKEBASE_RESOURCE", "").strip()


@dataclass(frozen=True)
class LakebaseAppResource:
    host: str
    database: str
    user: str
    port: int = 5432
    endpoint: str = ""

    @classmethod
    def from_env(cls) -> Optional["LakebaseAppResource"]:
        if not is_databricks_app():
            return None
        host, database, user = (
            os.getenv(key, "").strip() for key in ("PGHOST", "PGDATABASE", "PGUSER")
        )
        if not (host or database or user):
            return None
        if not all((host, database, user)):
            raise ValueError(
                "The Lakebase app resource must supply PGHOST, PGDATABASE and PGUSER"
            )
        port = int(os.getenv("PGPORT", "5432"))
        if not 1 <= port <= 65535:
            raise ValueError("Invalid PGPORT in the Lakebase app resource")
        return cls(host, database, user, port, lakebase_resource_name())

    def configuration(self) -> dict:
        return {
            "enabled": True,
            "database_type": "lakebase",
            "instance_status": "READY",
            "endpoint": self.host,
            "instance_name": self.endpoint or self.host,
            "database_name": self.database,
            "installation_managed": True,
        }


def fallback_trace_experiment(group_id: Optional[str]) -> Optional[str]:
    """The crew-traces experiment when the MLflow configuration names none.

    Callers use the configured experiment first (``mlflow_config`` /
    ``MLflowService.configured_crew_traces_experiment``). Without one:

    - inside Databricks Apps, the per-teamspace installation experiment
      (:meth:`DatabricksAppInstallation.experiment_name`) — private to the
      teamspace, unlike the old shared ``/Shared/kasal-crew-execution-traces``
      that every workspace user could read;
    - otherwise ``None``: the caller skips or reports it, never invents a path.
      Outside Apps the experiment comes from Configuration → MLflow (callers go
      through ``MLflowService.configured_crew_traces_experiment``).
    """
    installation = DatabricksAppInstallation.from_env()
    if installation.hosted:
        return installation.experiment_name(group_id) if group_id else None
    return None


def apps_data_dir(name: str) -> Optional[Path]:
    """App-relative data directory inside Databricks Apps, else ``None``.

    The home directory of an Apps container is not where an app keeps data
    (and is recreated with it), so inside Apps local stores default under the
    app's own tree instead of ``~``. This is still the container's filesystem:
    it does NOT survive a redeploy — anything that must persist belongs in
    Lakebase or a Unity Catalog volume.
    """
    if not on_databricks_apps():
        return None
    from src.utils.paths import BACKEND_ROOT

    return BACKEND_ROOT / "data" / name


# ---------------------------------------------------------------------------
# Which PostgreSQL schema holds this installation's tables.
#
# By default the apps on one database SHARE one schema, ``kasal_shared`` (see
# "Several apps, one schema" below), so a horizontally scaled Kasal, or an app
# that is re-created, finds the same data.
#
# Every Databricks App connects as its own service principal, and PostgreSQL
# lets only an object's OWNER alter or index it; no GRANT confers that. So apps
# share a schema by acting as one owner role. Without that role an app still
# uses ``kasal_shared``, as its own role (the replicas of one app share its
# principal); others join once the role exists. With sharing switched off
# (``KASAL_DB_OWNER_ROLE=""``) each installation gets a schema of its own, named
# after the identity that creates (and therefore owns) it — the same identity
# its encryption material is scoped to (``utils/databricks_app_keys.py``).
#
# Startup decides the schema once (``db/installation_schema.py``) and pins it in
# ``KASAL_DB_SCHEMA``; engines, children (``KASAL_*`` is inherited) and every
# query that names the schema read it back through :func:`database_schema`.
# ---------------------------------------------------------------------------

#: Where Kasal kept its tables before installations had a schema each, and
#: still the schema outside Databricks Apps.
LEGACY_DATABASE_SCHEMA = "kasal"

#: Lower-case, unquoted PostgreSQL identifier (at most 63 bytes), not ``pg_*``.
#: Only such names are accepted, so a schema name is always safe to put in SQL.
_SCHEMA_NAME = re.compile(r"(?!pg_)[a-z_][a-z0-9_]{0,62}")


#: Where pgvector belongs: every installation's search path includes it.
PGVECTOR_HOME = "public"


def _checked_schema(name: str, variable: str = "KASAL_DB_SCHEMA") -> str:
    if not _SCHEMA_NAME.fullmatch(name):
        raise ValueError(
            f"{variable} must be a lower-case PostgreSQL identifier "
            f"(letters, digits, underscores; at most 63; not pg_*), got {name!r}"
        )
    return name


def configured_database_schema(
    env: Optional[Mapping[str, str]] = None,
) -> Optional[str]:
    """The schema set in ``KASAL_DB_SCHEMA`` (validated), or None."""
    env = os.environ if env is None else env
    configured = (env.get("KASAL_DB_SCHEMA") or "").strip()
    return _checked_schema(configured) if configured else None


def own_database_schema(env: Optional[Mapping[str, str]] = None) -> str:
    """``kasal_<16 hex>`` for a Databricks App identity, else ``kasal``.

    The schema of an installation that does not share: derived from the
    workspace and the app's service principal, so it is stable for the life of
    an installation and differs between installations.
    """
    env = os.environ if env is None else env
    installation = DatabricksAppInstallation.from_env(env)
    client_id = (env.get("DATABRICKS_CLIENT_ID") or "").strip()
    if not installation.hosted or not client_id:
        return LEGACY_DATABASE_SCHEMA
    digest = hashlib.sha256(
        f"{installation.workspace_id}:{client_id}".encode()
    ).hexdigest()
    return f"{LEGACY_DATABASE_SCHEMA}_{digest[:16]}"


def default_database_schema(env: Optional[Mapping[str, str]] = None) -> str:
    """``kasal_shared`` for a Databricks App, unless sharing is switched off.

    Outside Apps (or without an app identity) ``kasal``; with
    ``KASAL_DB_OWNER_ROLE=""`` the installation's own schema
    (:func:`own_database_schema`).
    """
    env = os.environ if env is None else env
    own = own_database_schema(env)
    if own == LEGACY_DATABASE_SCHEMA or configured_owner_role(env) is None:
        return own
    return SHARED_DATABASE_SCHEMA


def database_schema(env: Optional[Mapping[str, str]] = None) -> str:
    """The schema this process uses: the configured or pinned one, else the default."""
    return configured_database_schema(env) or default_database_schema(env)


def pin_database_schema(name: str) -> None:
    """Use ``name`` from now on, here and in every child process started later."""
    os.environ["KASAL_DB_SCHEMA"] = _checked_schema(name)


def pgvector_schema(env: Optional[Mapping[str, str]] = None) -> str:
    """The schema holding pgvector's type and operator classes: ``public``,
    unless startup found it elsewhere (``KASAL_DB_PGVECTOR_SCHEMA``)."""
    env = os.environ if env is None else env
    found = (env.get("KASAL_DB_PGVECTOR_SCHEMA") or "").strip()
    return (
        _checked_schema(found, "KASAL_DB_PGVECTOR_SCHEMA") if found else PGVECTOR_HOME
    )


def pin_pgvector_schema(name: str) -> None:
    """Where startup found pgvector, for every later engine and child process."""
    os.environ["KASAL_DB_PGVECTOR_SCHEMA"] = _checked_schema(
        name, "KASAL_DB_PGVECTOR_SCHEMA"
    )


# ---------------------------------------------------------------------------
# Several apps, one schema (the default).
#
# Apps that share data (a horizontally scaled Kasal, or several apps over one
# database) share a schema owned by one NOLOGIN role that each app's service
# principal may SET ROLE to: every connection acts as that role, so every
# object (including tables created at runtime) has ONE owner that all of them
# can alter, and no app's principal owns anything that outlives it.
#
# Startup acts as the role when it EXISTS on the database (``src/deploy.py``
# creates it and makes each app a member; an administrator can) and pins it in
# ``KASAL_DB_ROLE`` for every engine and child process.
# ---------------------------------------------------------------------------

#: The role apps share a schema under, unless ``KASAL_DB_OWNER_ROLE`` names
#: another (empty: never share).
DEFAULT_OWNER_ROLE = "kasal_owner"

#: Where apps that share an owner role keep their tables, unless
#: ``KASAL_DB_SCHEMA`` names another.
SHARED_DATABASE_SCHEMA = "kasal_shared"


def configured_owner_role(env: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """The shared owner role to look for: ``KASAL_DB_OWNER_ROLE``, else the default."""
    env = os.environ if env is None else env
    configured = env.get("KASAL_DB_OWNER_ROLE")
    if configured is None:
        return DEFAULT_OWNER_ROLE
    configured = configured.strip()
    return _checked_schema(configured, "KASAL_DB_OWNER_ROLE") if configured else None


def database_role(env: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """The role every Lakebase connection acts as (``KASAL_DB_ROLE``), or None."""
    env = os.environ if env is None else env
    pinned = (env.get("KASAL_DB_ROLE") or "").strip()
    return _checked_schema(pinned, "KASAL_DB_ROLE") if pinned else None


def pin_database_role(name: str) -> None:
    """Act as ``name`` on every later connection, here and in child processes."""
    os.environ["KASAL_DB_ROLE"] = _checked_schema(name, "KASAL_DB_ROLE")


# ---------------------------------------------------------------------------
# What a child process may inherit.
#
# Crew/flow subprocesses and the MCP tool helper are Kasal code running for ONE
# workspace; the server that spawns them serves MANY. A child therefore gets an
# ALLOW-LISTED environment — platform facts, Kasal's own settings, process
# control, database connection and logging — and never a workspace credential.
# Children fetch their workspace's keys through the services (ApiKeysService /
# get_auth_context), exactly like the parent.
# ---------------------------------------------------------------------------

#: Read by the OS, Python and HTTP/TLS libraries rather than by Kasal code.
_PROCESS_ENV_NAMES = frozenset(
    {
        # Process basics.
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "TERM",
        "LANG",
        "LANGUAGE",
        "TZ",
        "TMPDIR",
        "TEMP",
        "TMP",
        "SYSTEMROOT",
        "PYTHONPATH",
        "PYTHONUNBUFFERED",
        "PYTHONHASHSEED",
        "PYTHONIOENCODING",
        "VIRTUAL_ENV",
        # TLS trust and egress proxies (corporate networks).
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
    }
)

#: Kasal's own settings without a namespace prefix (see config/settings.py).
#: Each must be read somewhere in ``src/`` — tests/unit/core checks it.
_KASAL_ENV_NAMES = frozenset(
    {
        "SYNC_DATABASE_URI",
        "ENCRYPTION_KEY",  # the app's at-rest key: children decrypt DB secrets
        "ENVIRONMENT",
        "DEBUG_MODE",
        "USE_NULLPOOL",
        "SQL_DEBUG",
        "SEED_DEBUG",
        "LOCAL_DEV_AUTH",
    }
)

#: Exact names a child inherits.
CHILD_ENV_NAMES = _PROCESS_ENV_NAMES | _KASAL_ENV_NAMES

#: Prefixes a child inherits: every ``DATABRICKS_*`` the Apps platform injects
#: (the app service principal included, so a child authenticates as the app),
#: the Lakebase ``PG*`` binding, the app.yaml ``KASAL_*`` bindings and process
#: control, and database/logging/tracing configuration. Kasal's tuning knobs are
#: not here: they are Configuration settings a child loads from the database
#: (``engine_settings``), not variables it inherits. Only list a prefix that
#: something in ``src/`` actually reads — ``tests/unit/core/`` checks it.
CHILD_ENV_PREFIXES = (
    "DATABRICKS_",
    "PG",
    "KASAL_",
    "POSTGRES_",
    "DATABASE_",
    "SQLITE_",
    "LOG_",
    "LC_",
    "MLFLOW_",
    "OTEL_",
    "CREWAI_",
)

#: A name shaped like a credential. Even under an allowed prefix it is dropped
#: unless listed in :data:`CHILD_ENV_CREDENTIALS`.
_CREDENTIAL_NAME = re.compile(r"(_API_KEY|_TOKEN|_SECRET|PASSWORD)$")

#: Credential-shaped names a child still needs: the app service principal the
#: platform injects, and the operator's own database password (local Postgres).
CHILD_ENV_CREDENTIALS = frozenset({"DATABRICKS_CLIENT_SECRET", "POSTGRES_PASSWORD"})

#: A PAT a developer exported in their shell. Passed to children OUTSIDE
#: Databricks Apps only (single-user local dev); never inside, where the
#: environment is shared by every workspace the server serves.
LOCAL_DEV_PAT_NAMES = frozenset({"DATABRICKS_TOKEN", "DATABRICKS_API_KEY"})


def child_env_allowed(name: str, *, hosted: Optional[bool] = None) -> bool:
    """Whether a child process may inherit the variable ``name``."""
    if name in LOCAL_DEV_PAT_NAMES:
        return not (is_databricks_app() if hosted is None else hosted)
    if _CREDENTIAL_NAME.search(name) and name not in CHILD_ENV_CREDENTIALS:
        return False
    return name in CHILD_ENV_NAMES or name.startswith(CHILD_ENV_PREFIXES)


def child_environment(env: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    """An allow-listed copy of ``env`` (default ``os.environ``) for a child."""
    source = os.environ if env is None else env
    hosted = DatabricksAppInstallation.from_env(source).hosted
    return {k: v for k, v in source.items() if child_env_allowed(k, hosted=hosted)}


def restrict_environment_to_child_allow_list() -> List[str]:
    """Drop every non-allow-listed variable from THIS process's environment.

    The first thing a spawned crew/flow interpreter does. ``multiprocessing``
    spawn cannot be handed an environment, so the child applies the allow-list
    to what it inherited. Returns the names removed (for a debug log; values
    are never logged).
    """
    hosted = is_databricks_app()
    removed = [k for k in list(os.environ) if not child_env_allowed(k, hosted=hosted)]
    for name in removed:
        os.environ.pop(name, None)
    return removed
