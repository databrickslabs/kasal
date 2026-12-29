"""The app service principal's OAuth token, minted and cached on ``DatabricksAuth``.

A mixin: ``DatabricksAuth`` (``utils/databricks_auth.py``) owns the state and
inherits these steps. The token comes from the SDK's OAuth M2M provider first,
then from the workspace's OIDC endpoint (``service_principal_oauth``), and is kept
until it is within ``_token_refresh_buffer`` seconds of its expiry.
"""

import logging
import time
from typing import Optional

import httpx

from src.utils.service_principal_oauth import client_credentials_token, sdk_bearer_token

logger = logging.getLogger(__name__)

#: What the SDK raises while it mints: ValueError for its configuration and for a
#: refused grant, OSError for the call (requests errors and DatabricksError are
#: OSError), NotImplementedError for a token response it cannot read.
SDK_MINT_ERRORS = (ValueError, OSError, NotImplementedError)

#: What the OIDC request raises: httpx transport errors, and ValueError for a body
#: that is not JSON.
OIDC_MINT_ERRORS = (httpx.HTTPError, ValueError)


class ServicePrincipalTokenCache:
    """Mint the service principal's token and keep it until it nears expiry."""

    _workspace_host: Optional[str]
    _client_id: Optional[str]
    _client_secret: Optional[str]
    _service_token: Optional[str]
    _service_token_fetched_at: Optional[float]
    _service_token_expires_in: int
    _token_refresh_buffer: int

    def _is_service_token_expired(self) -> bool:
        """Whether the cached token is missing, expired or about to expire."""
        if not self._service_token or not self._service_token_fetched_at:
            return True

        elapsed = time.time() - self._service_token_fetched_at
        # Expired once it is within the refresh buffer of its actual expiry
        return elapsed >= (self._service_token_expires_in - self._token_refresh_buffer)

    async def _refresh_service_token(self) -> Optional[str]:
        """Mint a new token and cache it; None when it cannot be minted."""
        logger.info("Refreshing service principal OAuth token")
        new_token = await self._get_service_principal_token()
        if not new_token:
            logger.debug("Failed to refresh service principal token")
            return None
        self._service_token = new_token
        self._service_token_fetched_at = time.time()
        logger.info("Service principal token refreshed successfully")
        return new_token

    async def _get_service_principal_token(self) -> Optional[str]:
        """The SDK's OAuth M2M token, else the manual client-credentials flow."""
        if not self._client_id or not self._client_secret:
            logger.error(
                "Missing client credentials for service principal authentication"
            )
            return None

        # The manual flow runs when the SDK fails or hands back no Bearer header.
        try:
            token = sdk_bearer_token(
                self._workspace_host, self._client_id, self._client_secret
            )
        except SDK_MINT_ERRORS as sdk_error:
            logger.debug("SDK OAuth failed, trying manual approach: %s", sdk_error)
            token = None
        if token is not None:
            self._service_token = token
            self._service_token_fetched_at = time.time()
            logger.info("Successfully obtained service principal OAuth token via SDK")
            return token
        return await self._manual_oauth_flow()

    async def _manual_oauth_flow(self) -> Optional[str]:
        """The client-credentials grant against the workspace's OIDC endpoint."""
        if not (self._workspace_host and self._client_id and self._client_secret):
            logger.error("No workspace host / SPN credentials available for OAuth")
            return None

        try:
            minted = await client_credentials_token(
                self._workspace_host, self._client_id, self._client_secret
            )
        except OIDC_MINT_ERRORS as e:
            # The caller reports the missing token; this says why.
            logger.warning("Error in manual OAuth flow: %s", e)
            return None
        if minted is None:
            return None
        access_token, self._service_token_expires_in = minted
        self._service_token = access_token
        self._service_token_fetched_at = time.time()
        logger.info(
            "Successfully obtained OAuth token via manual flow (expires in %ss)",
            self._service_token_expires_in,
        )
        return access_token
