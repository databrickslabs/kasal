"""Who a Lakebase connection authenticates as: the app's SPN, else a PAT.

OBO is NEVER used for Lakebase. Deployed (Databricks Apps), the platform's
service principal (client id + secret) signs in with OAuth M2M; in local dev a
PAT from API Keys or the Databricks CLI profile does.

``db.lakebase_session.LakebaseSessionFactory`` caches the client this returns.
"""

import logging
from typing import Dict, Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.useragent import with_product

from src.utils.databricks_app import service_principal_env
from src.utils.telemetry import KASAL_BASE, VERSION, KasalProduct

logger = logging.getLogger(__name__)

# Cached SPN credentials, captured the first time all three env vars are present.
# CRITICAL (deployed Databricks Apps): the crew subprocess is multi-threaded and
# an env-swapping auth helper used to temporarily POP
# DATABRICKS_CLIENT_ID/SECRET/HOST from the PROCESS-GLOBAL os.environ during
# every workspace-client creation. The knowledge search runs in a CrewAI tool
# worker thread; if it reads os.getenv() during another thread's strip window it
# sees None, skips SPN, and the run fails to reach Lakebase ("Failed to create
# workspace client"). Caching the creds once makes Lakebase auth immune to that
# transient race.
_SPN_CREDS_CACHE: Dict[str, str] = {}


def resolve_spn_creds() -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Return (client_id, client_secret, host), preferring live env but falling
    back to the cached snapshot when a concurrent strip window blanked them."""
    client_id, client_secret, host = service_principal_env()
    if client_id and client_secret and host:
        # Fully present — refresh the cache for future racy reads.
        _SPN_CREDS_CACHE.update(
            client_id=client_id, client_secret=client_secret, host=host
        )
        return client_id, client_secret, host
    # One or more were stripped by a concurrent env swap; use the cache.
    cached = _SPN_CREDS_CACHE
    if cached.get("client_id") and cached.get("client_secret") and cached.get("host"):
        logger.info(
            "[LAKEBASE SESSION] SPN env vars transiently absent (concurrent "
            "env swap); using cached SPN credentials"
        )
        return cached["client_id"], cached["client_secret"], cached["host"]
    return client_id, client_secret, host


# Eager snapshot at import: the crew subprocess inherits the app's SPN env from
# its parent, so the creds are present here BEFORE any crew thread starts
# running an env swap — capturing them now guarantees the cache is
# populated even if the very first Lakebase auth races with a strip window.
resolve_spn_creds()


async def lakebase_workspace_client(group_id: Optional[str]) -> WorkspaceClient:
    """A workspace client for Lakebase, by priority (OBO is NEVER used):

    1. SPN OAuth (client credentials) — for deployed Databricks Apps
    2. PAT — from API Keys Service or Databricks CLI profile

    Raises ValueError when neither is configured.
    """
    # Resolved race-safe (see resolve_spn_creds): a concurrent env strip in
    # another crew thread must not make us fall through to PAT and fail.
    client_id, client_secret, host = resolve_spn_creds()
    if client_id and client_secret and host:
        logger.info("[LAKEBASE SESSION] Using SPN OAuth (client credentials)")
        # auth_type names the credentials passed, so a PAT in the env cannot
        # conflict — and nothing is popped from the process env (that pop
        # raced every other thread; issue #8).
        with_product(f"{KASAL_BASE}_{KasalProduct.LAKEBASE}", VERSION)
        client = WorkspaceClient(
            host=host,
            client_id=client_id,
            client_secret=client_secret,
            auth_type="oauth-m2m",
        )
        logger.info("[LAKEBASE SESSION] SPN WorkspaceClient created successfully")
        return client

    # PAT — pass user_token=None to skip OBO entirely. Pass group_id explicitly
    # so PAT lookup works in background threads where UserContext is not set.
    logger.info(
        "[LAKEBASE SESSION] No SPN credentials, trying PAT (local dev, group_id=%s)",
        group_id,
    )
    from src.utils.databricks_auth import get_workspace_client

    pat_client = await get_workspace_client(user_token=None, group_id=group_id)
    if not pat_client:
        raise ValueError(
            "Failed to create workspace client for Lakebase. "
            "For deployed apps: set DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET. "
            "For local dev: configure a PAT via API Keys (Configuration → API Keys) or Databricks CLI profile."
        )
    logger.info("[LAKEBASE SESSION] Local dev WorkspaceClient created via PAT")
    return pat_client
