"""Where a Lakebase instance lives, and the credential that opens it.

An instance name resolves through one of two Databricks APIs: the provisioned
Database Instance API (``w.database``) or, when that does not know the name,
the autoscaling Postgres Project API (``w.postgres``). Both the connection host
and the database credential follow the same "provisioned first, then the
project" order, and a name neither API knows raises a legible
``LakebaseInstanceUnavailableError`` instead of the raw SDK ``NotFound``.

``db.lakebase_session.LakebaseSessionFactory`` calls these with its workspace
client; nothing here holds state.
"""

import logging
import uuid
from typing import Iterable, Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.postgres import Endpoint

from src.core.exceptions import LakebaseInstanceUnavailableError
from src.db.lakebase_errors import _is_not_found

logger = logging.getLogger(__name__)


def unavailable_message(instance_name: str, w: WorkspaceClient, orig: Exception) -> str:
    """Build an actionable message for a Lakebase instance that resolves nowhere."""
    host = getattr(getattr(w, "config", None), "host", None)
    where = f" in workspace {host}" if host else ""
    return (
        f"Lakebase instance/project '{instance_name}' is not available{where}. "
        f"Tried both the provisioned Database Instance API "
        f"(database.get_database_instance) and the autoscaling Postgres Project API "
        f"(postgres.list_endpoints) — neither could resolve it. This usually means the "
        f"instance is not provisioned in this workspace, the configured instance name is "
        f"wrong, or the process is authenticated to a different workspace. The "
        f"Lakebase-backed feature (e.g. CrewAI agent memory) is configured to use this "
        f"instance; provision it, correct the instance name, or disable the Lakebase "
        f"backend. Underlying error: {orig}"
    )


def first_endpoint_host(endpoints: Iterable[Endpoint]) -> Optional[str]:
    """The read-write host of the first autoscaling endpoint that reports one."""
    for ep in endpoints:
        hosts = ep.status.hosts if ep.status else None
        if hosts and hosts.host:
            return hosts.host
    return None


def list_autoscale_endpoints(w: WorkspaceClient, instance_name: str) -> list[Endpoint]:
    """The autoscaling project's endpoints.

    Raises LakebaseInstanceUnavailableError when the project is not found
    either: called only after the provisioned Database Instance API missed,
    so neither API knows this instance and a legible error beats the raw SDK
    NotFound buried in the memory drain.
    """
    try:
        return list(
            w.postgres.list_endpoints(
                parent=f"projects/{instance_name}/branches/production"
            )
        )
    except (OSError, ValueError) as autoscale_err:
        if _is_not_found(autoscale_err):
            raise LakebaseInstanceUnavailableError(
                unavailable_message(instance_name, w, autoscale_err)
            ) from autoscale_err
        raise


def _provisioned_dns(w: WorkspaceClient, instance_name: str) -> Optional[str]:
    """The provisioned instance's read-write DNS; raises if it is not ready."""
    instance = w.database.get_database_instance(name=instance_name)
    state_str = str(instance.state).upper()
    if "AVAILABLE" not in state_str and "READY" not in state_str:
        raise ValueError(
            f"Lakebase instance {instance_name} is not ready (state: {instance.state})"
        )
    return instance.read_write_dns


def resolve_dns(w: WorkspaceClient, instance_name: str) -> Optional[str]:
    """The host to connect to: the provisioned instance, else the project."""
    try:
        return _provisioned_dns(w, instance_name)
    except (OSError, ValueError) as e:
        if not _is_not_found(e):
            raise
    # Provisioned instance not found — try the autoscaling project API.
    logger.info("Instance %s not in DatabaseAPI, trying PostgresAPI", instance_name)
    return first_endpoint_host(list_autoscale_endpoints(w, instance_name))


def mint_instance_credential(w: WorkspaceClient, instance_name: str) -> str:
    """A fresh database token: the provisioned instance's, else the project's."""
    try:
        cred = w.database.generate_database_credential(
            request_id=str(uuid.uuid4()), instance_names=[instance_name]
        )
        db_token = cred.token
        if not db_token:  # SDK types it Optional; without one it is not valid
            raise ValueError(f"No database credential issued for {instance_name}")
        logger.info(
            "Refreshed Lakebase token for instance %s (length: %d)",
            instance_name,
            len(db_token),
        )
        return db_token
    except (OSError, ValueError) as e:
        if not _is_not_found(e):
            raise
        logger.info("Instance %s not in DatabaseAPI, trying PostgresAPI", instance_name)

    # Fall back to autoscaling project
    endpoints = list_autoscale_endpoints(w, instance_name)
    if not endpoints:
        raise ValueError(f"No endpoints found for project {instance_name}")
    endpoint_name = endpoints[0].name  # SDK: Optional, always set on list
    if not endpoint_name:
        raise ValueError(f"Unnamed endpoint listed for project {instance_name}")
    pg_token = w.postgres.generate_database_credential(endpoint=endpoint_name).token
    if not pg_token:  # SDK types it Optional; without one it is not valid
        raise ValueError(f"No database credential issued for project {instance_name}")
    logger.info(
        "Refreshed Lakebase token for project %s (length: %d)",
        instance_name,
        len(pg_token),
    )
    return pg_token
