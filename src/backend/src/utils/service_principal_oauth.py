"""Minting the app service principal's OAuth token (client credentials).

Two ways, tried in this order by ``DatabricksAuth._get_service_principal_token``
(``utils/databricks_auth.py``), which also caches the result: the SDK's own
OAuth M2M provider, else a direct request to the workspace's OIDC token
endpoint with the scopes the app's own token needs. Nothing here caches or
touches the process environment.
"""

import logging
from typing import Optional

import httpx
from databricks.sdk import WorkspaceClient

logger = logging.getLogger(__name__)

#: Granular OIDC scopes for the service principal's OWN token; not the app's
#: consent-screen user_api_scopes (manifest.yaml), used for OBO.
SERVICE_PRINCIPAL_SCOPES = (
    "sql",
    "sql.alerts",
    "sql.alerts-legacy",
    "sql.dashboards",
    "sql.data-sources",
    "sql.dbsql-permissions",
    "sql.queries",
    "sql.queries-legacy",
    "sql.query-history",
    "sql.statement-execution",
    "sql.warehouses",
    "vectorsearch.vector-search-endpoints",
    "vectorsearch.vector-search-indexes",
    "serving.serving-endpoints",
    "files.files",
    "dashboards.genie",
    "catalog.connections",
    "catalog.catalogs:read",
    "catalog.tables:read",
    "catalog.schemas:read",
)


def sdk_bearer_token(
    host: Optional[str], client_id: str, client_secret: str
) -> Optional[str]:
    """The SDK's OAuth M2M bearer token, or None when it hands back no Bearer header.

    The SDK's ``Config.authenticate()`` returns the headers to send, e.g.
    ``{"Authorization": "Bearer <token>"}``. Errors from the SDK propagate.
    """
    # auth_type="oauth-m2m" pins the SP credentials explicitly, so the PAT that
    # may also be in the env is ignored without stripping it (a strip here
    # raced every other thread — #8).
    w = WorkspaceClient(
        host=host,
        client_id=client_id,
        client_secret=client_secret,
        auth_type="oauth-m2m",
    )
    headers = w.config.authenticate()
    auth_header = headers.get("Authorization", "") if isinstance(headers, dict) else ""
    if auth_header.startswith("Bearer "):
        return auth_header[len("Bearer ") :]
    # Only the scheme is logged: the rest of the header is a credential.
    logger.debug(
        "Unexpected auth header format from SDK: %s",
        auth_header.split(" ", 1)[0] if auth_header else "(empty)",
    )
    return None


async def client_credentials_token(
    host: str, client_id: str, client_secret: str
) -> Optional[tuple[str, int]]:
    """``(access_token, expires_in)`` from the workspace's OIDC token endpoint.

    None when the endpoint refuses or answers without a token; transport
    errors propagate.
    """
    data = {
        "grant_type": "client_credentials",
        "scope": " ".join(SERVICE_PRINCIPAL_SCOPES),
    }
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    async with httpx.AsyncClient(timeout=30.0) as client:
        response = await client.post(
            f"{host}/oidc/v1/token",
            auth=(client_id, client_secret),
            data=data,
            headers=headers,
        )

    if response.status_code != 200:
        logger.error(
            "OAuth request failed with status %s: %s",
            response.status_code,
            response.text,
        )
        return None
    token_data = response.json()
    access_token: Optional[str] = token_data.get("access_token")
    if not access_token:
        logger.error("No access token in OAuth response")
        return None
    # Default to 3600 (1 hour) when the response names no lifetime.
    expires_in: int = token_data.get("expires_in", 3600)
    return access_token, expires_in
