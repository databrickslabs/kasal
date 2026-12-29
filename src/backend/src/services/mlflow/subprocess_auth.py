"""MLflow authentication inside a crew or flow subprocess: the app service principal.

MLflow in a run subprocess authenticates as the app's service principal only,
never on behalf of the user. This module reads those credentials, checks them
with one token mint, and leaves OAuth M2M as the process's single auth method.

NOTE: the Databricks Apps proxy redacts log lines containing words like
SECRET/TOKEN/BEARER. Use neutral wording in all logs.
"""

from __future__ import annotations

import logging
import os
from typing import NamedTuple, Optional

from src.utils.databricks_app import service_principal_env


class SpnCredentials(NamedTuple):
    """The app service principal the platform injected into this process."""

    host: str
    client_id: str
    client_secret: str


def spn_credentials(alog: logging.Logger) -> Optional[SpnCredentials]:
    """The SPN credentials from the environment, or None (MLflow skipped).

    ``import mlflow`` costs ~1.1s inside the subprocess critical path
    (spawn → kickoff). Environments without SPN credentials (all local
    dev, any app without injected client credentials) skip MLflow
    anyway, so check the cheap env vars before paying the import.

    MLflow auth: use SPN credentials (DATABRICKS_CLIENT_ID /
    DATABRICKS_CLIENT_SECRET / DATABRICKS_HOST) injected by the
    Databricks Apps platform.
    """
    client_id, client_secret, host = (value or "" for value in service_principal_env())

    alog.info(
        "[SUBPROCESS] MLflow auth env — host=%s, spn_id=%s, spn_cred=%s",
        "yes" if host else "no",
        "yes" if client_id else "no",
        "yes" if client_secret else "no",
    )

    # SPN credentials are required — skip MLflow if absent
    if not (host and client_id and client_secret):
        alog.warning("[SUBPROCESS] SPN credentials required for MLflow — skipping")
        return None
    return SpnCredentials(host, client_id, client_secret)


def authenticate_with_spn(
    credentials: SpnCredentials, alog: logging.Logger
) -> Optional[str]:
    """Verify the SPN credentials and keep them as the process's single auth.

    Returns ``"service_principal"``, or None when the SDK hands back an
    unexpected auth header. Failures propagate to the caller.
    """
    host, client_id, client_secret = credentials
    from databricks.sdk import WorkspaceClient as _WC

    alog.info("[SUBPROCESS] SDK imported OK")

    from databricks.sdk.useragent import with_product

    from src.utils.telemetry import KASAL_BASE, VERSION, KasalProduct

    with_product(f"{KASAL_BASE}_{KasalProduct.MLFLOW}", VERSION)
    # auth_type names the credentials passed: a PAT in the env, or a
    # DATABRICKS_AUTH_TYPE inherited from the parent mid-window, can
    # no longer redirect this client. Nothing is popped from the env.
    w = _WC(
        host=host,
        client_id=client_id,
        client_secret=client_secret,
        auth_type="oauth-m2m",
    )
    headers = w.config.authenticate()

    alog.info("[SUBPROCESS] authenticate() returned OK")
    auth_header = headers.get("Authorization", "")
    # The scheme only: any slice of the header could carry part of the token.
    alog.info(
        "[SUBPROCESS] auth header length=%d, scheme=%s",
        len(auth_header),
        auth_header.partition(" ")[0] or "(empty)",
    )
    if not auth_header.startswith("Bearer "):
        alog.warning("[SUBPROCESS] Unexpected auth header format")
        return None
    keep_unified_oauth_env(host)
    alog.info("[SUBPROCESS] MLflow configured with SPN OAuth M2M (unified auth)")
    return "service_principal"


def keep_unified_oauth_env(host: str) -> None:
    """Configure UNIFIED OAuth M2M auth for the rest of the process.

    SPN credentials verified. Configure UNIFIED OAuth M2M auth — the
    recommended pattern for Databricks Apps — by KEEPING host +
    client_id + client_secret so the SDK mints and refreshes tokens
    itself. This is required for MLflow UC trace storage, which builds
    its own WorkspaceClient() for the SQL-warehouse DDL. We do NOT
    downgrade to a static PAT (not recommended for Apps in production).
    """
    workspace_url = host.rstrip("/")
    if not workspace_url.startswith("http"):
        workspace_url = f"https://{workspace_url}"
    # CLIENT_ID / CLIENT_SECRET are already in the env (the platform
    # injected them; that is where they were read from above).
    os.environ["DATABRICKS_HOST"] = workspace_url
    os.environ["DATABRICKS_AUTH_TYPE"] = "oauth-m2m"
    # Remove static token vars so oauth-m2m is the SINGLE auth method
    # (the SDK errors with "more than one authorization method
    # configured" if a token is also present).
    for _k in ("DATABRICKS_TOKEN", "DATABRICKS_API_KEY"):
        os.environ.pop(_k, None)
