"""Bearer headers for ``DatabricksAuth``: OBO, then the service principal, then a PAT.

A mixin: ``DatabricksAuth`` (``utils/databricks_auth.py``) owns the state and
inherits these steps; its ``get_auth_headers`` loads the configuration and calls
``_get_unified_auth_headers``. New code uses ``get_auth_context().get_headers()``.
"""

import logging
from typing import Dict, Optional, Tuple

import httpx

from src.utils.service_principal_token import ServicePrincipalTokenCache

logger = logging.getLogger(__name__)

HeadersResult = Tuple[Optional[Dict[str, str]], Optional[str]]

#: Sent with every MCP server request: the servers answer as an event stream.
SSE_HEADERS = {
    "Accept": "text/event-stream",
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
}

#: What the SCIM ``Me`` check raises: httpx transport errors, and ValueError for a
#: body that is not JSON.
TOKEN_CHECK_ERRORS = (httpx.HTTPError, ValueError)


class BearerHeaderChain(ServicePrincipalTokenCache):
    """Pick the credential for a header: OBO, then the service principal, then a PAT."""

    _user_access_token: Optional[str]
    _api_token: Optional[str]

    async def _get_unified_auth_headers(
        self, mcp_server_url: Optional[str] = None, user_token: Optional[str] = None
    ) -> HeadersResult:
        """Headers from the first credential available: OBO → SPN → PAT."""
        # Method 1: OBO — this call's token, else one set on a private instance
        obo_token = user_token or self._user_access_token
        if obo_token:
            logger.info("Using OBO authentication with user access token")
            return self._create_bearer_headers(obo_token, mcp_server_url)

        # Method 2: the service principal. Fail closed: a configured app identity
        # never falls back to a PAT.
        if self._client_id and self._client_secret:
            return await self._service_principal_headers(mcp_server_url)

        # Method 3: PAT (Personal Access Token), only without an app identity
        if self._api_token:
            logger.info("Using PAT authentication")
            if await self._validate_token():
                return self._create_bearer_headers(self._api_token, mcp_server_url)
            logger.warning("PAT validation failed, trying next auth method")

        # No authentication method available — this is expected when
        # Databricks auth has not been configured yet; not an error.
        logger.debug("No authentication method available (tried OBO, SPN, PAT)")
        return None, "No Databricks authentication method available"

    async def _service_principal_headers(
        self, mcp_server_url: Optional[str]
    ) -> HeadersResult:
        """Headers with the cached service principal token, minting one when it expired."""
        logger.info("Using service principal OAuth authentication")
        token = self._service_token
        if self._is_service_token_expired() or not token:
            logger.info("Service token expired or not cached, refreshing...")
            token = await self._refresh_service_token()
        else:
            logger.info("Using cached service principal OAuth token")
        if not token:
            logger.warning("Failed to obtain service principal OAuth token")
            return None, "Service principal token unavailable"
        return self._create_bearer_headers(token, mcp_server_url)

    def _create_bearer_headers(
        self, token: str, mcp_server_url: Optional[str] = None
    ) -> Tuple[Dict[str, str], None]:
        """Bearer headers, with the event-stream headers for an MCP server."""
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        if mcp_server_url:
            headers.update(SSE_HEADERS)
        return headers, None

    async def _validate_token(self) -> bool:
        """Whether the workspace accepts the PAT, checked with a SCIM ``Me`` call."""
        if not self._api_token or not self._workspace_host:
            return False

        url = f"{self._workspace_host}/api/2.0/preview/scim/v2/Me"
        headers = {
            "Authorization": f"Bearer {self._api_token}",
            "Content-Type": "application/json",
        }
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.get(url, headers=headers)
            if response.status_code != 200:
                logger.error(
                    "Token validation failed with status %s", response.status_code
                )
                return False
            username = response.json().get("userName", "Unknown")
        except TOKEN_CHECK_ERRORS as e:
            # Reads as an invalid token: the caller tries the next method.
            logger.warning("Error validating token: %s", e)
            return False
        logger.info("Token validated for user: %s", username)
        return True
