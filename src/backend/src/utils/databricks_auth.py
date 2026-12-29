"""Databricks authentication: one chain, OBO → SPN → PAT, for every caller.

``get_auth_context()`` is the entry point; ``get_workspace_client()`` wraps it.

1. **OBO** — the request's user token (``X-Forwarded-Access-Token``, see
   ``extract_user_token_from_request``), validated once per token by a SCIM
   ``Me`` call off the event loop and cached (``auth_caches``).
2. **SPN** — the app's service principal (``DATABRICKS_CLIENT_ID``/``_SECRET``,
   injected by Databricks Apps): an OAuth M2M token, minted by
   ``service_principal_oauth`` and cached until it nears expiry. When the
   service principal is configured but its token cannot be minted, the call
   FAILS; it never falls back to a stored PAT.
3. **PAT** — reached only without a service principal: the workspace's PAT from
   the API keys table, looked up under ``group_id`` only (tenant isolation);
   then, local dev only (never inside Databricks Apps), a PAT exported in the
   shell or a CLI profile (``local_dev_credential``).

Database reads go through the registered auth store (``auth_store``). An
unregistered store raises ``AuthStoreNotRegistered`` past every broad handler
here, so a process that forgot to register it fails closed. Inside Databricks
Apps no environment variable is read as a PAT, and nothing here writes a token
into the process environment.

``get_databricks_auth_headers()`` and ``get_mcp_auth_headers()`` are legacy
wrappers; new code uses ``get_auth_context().get_headers()`` /
``.get_mcp_headers()``. See "Authentication Hierarchy" in ``src/backend/CLAUDE.md``.
"""

import asyncio
import logging
import os
from typing import Dict, Optional, Tuple
from urllib.parse import urlparse

from databricks.sdk import WorkspaceClient
from databricks.sdk.config import Config

# Re-exported: callers and tests reach it as src.utils.databricks_auth.*
from src.utils.auth_caches import _OBO_VALIDATION_CACHE as _OBO_VALIDATION_CACHE
from src.utils.auth_caches import _OBO_VALIDATION_CACHE_MAX as _OBO_VALIDATION_CACHE_MAX
from src.utils.auth_caches import (
    _OBO_VALIDATION_TTL_SECONDS as _OBO_VALIDATION_TTL_SECONDS,
)
from src.utils.auth_caches import _PAT_TOKEN_CACHE as _PAT_TOKEN_CACHE
from src.utils.auth_caches import _PAT_TOKEN_TTL_SECONDS as _PAT_TOKEN_TTL_SECONDS
from src.utils.auth_caches import invalidate_pat_cache as invalidate_pat_cache
from src.utils.auth_context import AuthContext, Renewer
from src.utils.auth_resolution import _RESOLVING_AUTH as _RESOLVING_AUTH
from src.utils.auth_store import AuthStoreNotRegistered, auth_store
from src.utils.bearer_auth_headers import SSE_HEADERS, BearerHeaderChain
from src.utils.credential_renewal import service_principal_renewer
from src.utils.databricks_app import service_principal_env
from src.utils.databricks_mcp_cli import get_mcp_access_token
from src.utils.obo_validation import SDK_CALL_ERRORS, obo_context
from src.utils.request_identity import (
    extract_user_token_from_request as extract_user_token_from_request,
)
from src.utils.run_credential import current_primed_credential, record_primed_credential

# Bound here because get_auth_context calls it by this name, which tests replace.
from src.utils.stored_pat import database_pat as _database_pat

logger = logging.getLogger(__name__)
_OptStr = Optional[str]
PRIME_TIMEOUT_SECONDS = 60.0


class DatabricksAuth(BearerHeaderChain):
    """The process's Databricks auth configuration, and the legacy header chain.

    Holds the workspace host, the app service principal's credentials and its
    cached token. Minting the token is ``ServicePrincipalTokenCache``'s
    (``service_principal_token``); picking a credential for a header is
    ``BearerHeaderChain``'s (``bearer_auth_headers``).
    """

    def __init__(self) -> None:
        self._api_token: Optional[str] = None
        self._workspace_host: Optional[str] = None
        self._config_loaded = False
        self._user_access_token: Optional[str] = None
        self._client_id: Optional[str] = None
        self._client_secret: Optional[str] = None
        # Token expiration tracking
        self._service_token: Optional[str] = None
        self._service_token_fetched_at: Optional[float] = None
        self._service_token_expires_in: int = 3600  # Default 1 hour
        self._token_refresh_buffer: int = 300  # Refresh 5 minutes before expiration

    async def _load_config(self) -> bool:
        """Load configuration from services if not already loaded."""
        if self._config_loaded:
            return True

        try:
            # First, check for OAuth environment variables (for service principal auth)
            self._check_oauth_environment()

            # Workspace host and AI Gateway toggle from the database, through the
            # registered auth store. An unregistered store raises (fail-closed).
            try:
                settings = await auth_store().workspace_settings()
                if (
                    settings is not None
                    and settings.workspace_url
                    and not self._workspace_host
                ):
                    self._workspace_host = settings.workspace_url.rstrip("/")
                    if not self._workspace_host.startswith("https://"):
                        self._workspace_host = f"https://{self._workspace_host}"
                    logger.info(
                        f"Loaded workspace host from database: {self._workspace_host}"
                    )

                # Mirror the AI Gateway toggle into the environment so
                # DatabricksURLUtils routes LLM/embedding traffic correctly
                # (covers both the API server and the execution subprocess,
                # which both reach this code path via get_auth_context()).
                if settings is not None:
                    from src.utils.databricks_url_utils import DatabricksURLUtils

                    gateway_on = settings.ai_gateway_enabled
                    os.environ[DatabricksURLUtils.AI_GATEWAY_ENV_VAR] = (
                        "true" if gateway_on else "false"
                    )
                    logger.debug(
                        f"AI Gateway routing {'enabled' if gateway_on else 'disabled'} from Databricks config"
                    )
            except AuthStoreNotRegistered:
                raise
            except Exception as e:
                logger.warning(f"Could not load database configuration: {e}")

            # Try SDK auto-detection for workspace host if not set
            if not self._workspace_host:
                try:
                    sdk_config = Config()
                    if sdk_config.host:
                        self._workspace_host = sdk_config.host
                        logger.info(
                            f"Auto-detected workspace host: {self._workspace_host}"
                        )
                except Exception as e:
                    logger.debug(f"SDK auto-detection failed: {e}")

            # NOTE: PAT token loading is now done per-request in get_auth_context()
            # This is because we need the group_id from UserContext, which is only
            # available during request processing, not during initialization

            self._config_loaded = True
            return True

        except AuthStoreNotRegistered:
            raise
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            return False

    def _check_oauth_environment(self) -> None:
        """Check for OAuth credentials in environment variables (for service principal auth)."""
        try:
            # Check for OAuth environment variables
            client_id, client_secret, databricks_host = service_principal_env()

            # If we have OAuth credentials, store them for SPN auth
            if client_id and client_secret:
                self._client_id = client_id
                self._client_secret = client_secret
                logger.info(
                    "Found OAuth credentials for service principal authentication"
                )

            # Set workspace host from environment if available
            if databricks_host:
                if not databricks_host.startswith("https://"):
                    databricks_host = f"https://{databricks_host}"
                self._workspace_host = databricks_host.rstrip("/")
                logger.info(
                    f"Using workspace host from environment: {self._workspace_host}"
                )

        except Exception as e:
            logger.debug(f"Error checking OAuth environment: {e}")

    def set_user_access_token(self, user_token: str) -> None:
        """Set user access token for OBO authentication."""
        self._user_access_token = user_token
        logger.info("User access token set for OBO authentication")

    async def get_auth_headers(
        self, mcp_server_url: Optional[str] = None, user_token: Optional[str] = None
    ) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
        """
        Get authentication headers for Databricks API calls.

        Args:
            mcp_server_url: Optional MCP server URL (for MCP-specific headers)
            user_token: Optional user access token for OBO authentication

        Returns:
            Tuple[Optional[Dict[str, str]], Optional[str]]: Headers dict and error message if any
        """
        try:
            if mcp_server_url and urlparse(mcp_server_url).scheme.lower() != "https":
                return None, "Automatic Databricks authentication requires HTTPS"
            # Load config if needed
            if not await self._load_config():
                return None, "Failed to load Databricks configuration"

            # Pass the user token per call, never store it: this instance is the
            # process-wide singleton, so a stored token would serve the NEXT
            # tokenless caller (memory sweep, MCP fallback) as this user.
            return await self._get_unified_auth_headers(mcp_server_url, user_token)

        except AuthStoreNotRegistered:
            raise
        except Exception as e:
            logger.error(f"Error getting auth headers: {e}")
            return None, str(e)

    def get_workspace_host(self) -> Optional[str]:
        """Get the workspace host."""
        return self._workspace_host

    async def get_workspace_url(self) -> Optional[str]:
        """Get the workspace URL (async version of get_workspace_host)."""
        if not self._config_loaded:
            await self._load_config()
        return self._workspace_host


# Global instance for easy access
_databricks_auth = DatabricksAuth()


def reset_auth_config_cache() -> None:
    """
    Invalidate the cached Databricks configuration so the next
    get_auth_context() call reloads the workspace host and the AI Gateway
    toggle from the database. Called when the Databricks configuration is saved
    so changes take effect without a restart.
    """
    _databricks_auth._config_loaded = False
    _databricks_auth._workspace_host = None
    logger.info(
        "Databricks auth config cache invalidated; will reload on next auth context"
    )


async def get_databricks_auth_headers(
    host: _OptStr = None, mcp_server_url: _OptStr = None, user_token: _OptStr = None
) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
    """
    Get authentication headers for Databricks API calls.

    Args:
        host: Optional host (for compatibility, ignored since we get it from config)
        mcp_server_url: Optional MCP server URL
        user_token: Optional user access token for OBO authentication

    Returns:
        Tuple[Optional[Dict[str, str]], Optional[str]]: Headers dict and error message if any
    """
    return await _databricks_auth.get_auth_headers(mcp_server_url, user_token)


async def validate_databricks_connection() -> Tuple[bool, Optional[str]]:
    """
    Validate the Databricks connection.

    Returns:
        Tuple[bool, Optional[str]]: (is_valid, error_message)
    """
    try:
        if not await _databricks_auth._load_config():
            return False, "Failed to load configuration"

        is_valid = await _databricks_auth._validate_token()
        if is_valid:
            return True, None
        else:
            return False, "Token validation failed"

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"Error validating connection: {e}")
        return False, str(e)


def local_dev_pat() -> Optional[str]:
    """A PAT from ``DATABRICKS_TOKEN`` / ``DATABRICKS_API_KEY`` — local dev only.

    A developer running Kasal outside Databricks Apps may export a PAT in their
    shell, or name a CLI profile (renewed on each use, see local_profile_auth);
    both are single-user. Inside Apps this always returns None.
    """
    return local_dev_credential()[0]


def local_dev_credential() -> Tuple[Optional[str], Optional[Renewer]]:
    """``local_dev_pat()`` and, when that token came from the CLI profile, its renewer.

    An exported PAT wins over the profile and is static. A profile token is asked
    for again on each use, so it gets a renewer (see credential_renewal).
    """
    from src.config.settings import settings
    from src.utils.databricks_app import is_databricks_app
    from src.utils.local_profile_auth import local_profile_token, profile_renewer

    if is_databricks_app():
        return None, None
    for env_key in ("DATABRICKS_TOKEN", "DATABRICKS_API_KEY"):
        env_val = os.environ.get(env_key)
        if env_val:
            logger.info(
                f"[AUTH] Priority 2b: PAT from environment ({env_key}), local dev"
            )
            return env_val, None
    token = local_profile_token()
    if token is None:
        return None, None
    return token, profile_renewer(settings.KASAL_LOCAL_PROFILE.strip())


async def prime_run_credential() -> bool:
    """Resolve this child's credential now, on the calling (owning) loop.

    Moved here from ``run_credential``, which must not depend on this chain: the
    run credential is resolved by ``get_auth_context`` itself, so the function that
    does it lives beside it. See ``run_credential`` for what a primed credential is.

    Returns whether a credential was primed. A failure or a timeout leaves the
    process unprimed: lookups then go the normal way, as they did before. An
    unregistered auth store is not a failure to prime past: it raises.
    """
    from src.utils.user_context import UserContext

    group_context = UserContext.get_group_context()
    primary = (
        getattr(group_context, "primary_group_id", None) if group_context else None
    )
    try:
        auth = await asyncio.wait_for(get_auth_context(), PRIME_TIMEOUT_SECONDS)
    except AuthStoreNotRegistered:
        raise
    except Exception as error:  # noqa: BLE001 - priming is an optimisation
        logger.warning(
            "[AUTH] run credential not primed (%s); lookups stay per call",
            type(error).__name__,
        )
        return False
    record_primed_credential(primary, auth)
    return True


async def service_principal_token() -> Optional[str]:
    """The app service principal's bearer token, or None when it is not configured or cannot be minted.

    Cached until it nears expiry; the same token the chain's SPN step sends.
    """
    if not (_databricks_auth._client_id and _databricks_auth._client_secret):
        return None
    if _databricks_auth._is_service_token_expired():
        return await _databricks_auth._refresh_service_token()
    return _databricks_auth._service_token


async def _service_principal_context(
    workspace_url: str, client_id: str, client_secret: str
) -> Optional[AuthContext]:
    """The SPN step of get_auth_context: the app identity, or None (no PAT fallback)."""
    token = await service_principal_token()
    if not token:
        logger.warning(
            "[AUTH] Priority 2: service principal token unavailable; not falling back to a stored PAT"
        )
        return None
    logger.debug("[AUTH] Priority 2: ✓ Service Principal authentication successful")
    return AuthContext(
        token=token,
        workspace_url=workspace_url,
        auth_method="service_principal",
        user_identity=None,
        renew=service_principal_renewer(workspace_url, client_id, client_secret),
    )


async def get_auth_context(
    user_token: Optional[str] = None,
    group_id: Optional[str] = None,
    skip_db_auth: bool = False,
) -> Optional[AuthContext]:
    """
    Get authentication context with token, headers, and environment.
    This is the UNIFIED authentication function - use this for all Databricks authentication.

    Authentication Priority Chain (applies to ALL services):
    1. OBO (On-Behalf-Of) - User token from request headers (if provided)
    2. SPN (Service Principal) - OAuth with client credentials, when configured;
       if its token cannot be minted the call fails (no PAT fallback)
    3. PAT (Personal Access Token) - From API Keys Service with group_id, only when
       no service principal is configured (skipped if skip_db_auth=True); then
       local dev only (env PAT or CLI profile, never inside Databricks Apps)

    Args:
        user_token: Optional user access token for OBO authentication.
                   If None, skips OBO and uses SPN, then PAT (service-level auth).
        group_id: Optional group_id for PAT lookup. If not provided, will try
                 to get from UserContext. Useful for background threads where
                 UserContext is not available.
        skip_db_auth: If True, skip authentication methods that require database access
                      (PAT lookup). Use this when called from callbacks during active
                      database transactions to avoid session conflicts.

    Returns:
        AuthContext with all authentication artifacts, or None if auth failed

    Examples:
        auth = await get_auth_context(user_token=user_token)  # OBO
        auth = await get_auth_context(group_id="g")  # service-level
    """
    try:
        logger.debug(
            f"get_auth_context called with user_token={'SET' if user_token else 'None'}"
        )

        # Load configuration
        if not await _databricks_auth._load_config():
            logger.error("Failed to load Databricks configuration")
            return None

        # Ensure workspace host is set
        if not _databricks_auth._workspace_host:
            from src.utils.databricks_app import is_databricks_app

            if is_databricks_app():
                logger.error("No workspace host available after config load")
            else:
                logger.debug(
                    "Databricks authentication unavailable: no workspace configured"
                )
            return None

        workspace_url = _databricks_auth._workspace_host

        # Unified authentication chain: OBO → SPN → PAT (applies to ALL services)
        logger.debug("[AUTH] Starting unified authentication chain: OBO → SPN → PAT")

        # Priority 1: OBO (On-Behalf-Of) when a user token is provided. A token the
        # workspace refuses falls through to the service principal and the PAT.
        if user_token:
            obo = await obo_context(user_token, workspace_url)
            if obo is not None:
                return obo
        else:
            logger.debug("[AUTH] Priority 1: No user token provided, skipping OBO")

        # A spawned run primed its credential on its own loop (run_credential): no
        # PAT lookup from a worker loop, and a renewable token is asked for now.
        if not skip_db_auth:
            is_primed, primed = await current_primed_credential(group_id)
            if is_primed:
                return primed

        # Priority 2: the app's service principal, when it is configured. With no
        # user token this is the app's own identity, so a run never acts as a
        # teamspace member's PAT while the app identity exists. A failed mint fails
        # the call; it does not fall back to a PAT.
        client_id = _databricks_auth._client_id
        client_secret = _databricks_auth._client_secret
        if client_id and client_secret:
            return await _service_principal_context(
                workspace_url, client_id, client_secret
            )
        logger.debug(
            "[AUTH] Priority 2: Service principal credentials not configured, skipping SPN"
        )

        # Priority 3: the group's stored PAT. Reached only without an app identity
        # (local dev, a non-Apps install). SECURITY: looked up under group_id only.
        # Skip this step if skip_db_auth=True (avoids session conflicts during transactions)
        pat_token = None
        if skip_db_auth:
            logger.info("[AUTH] Priority 3: Skipping PAT lookup (skip_db_auth=True)")
        else:
            pat_token = await _database_pat(group_id)

        # Priority 3b (LOCAL DEV ONLY): a PAT exported in the developer's shell.
        # Never inside Databricks Apps: there the process environment is shared
        # by every workspace this server serves, so a token found in it belongs
        # to nobody in particular (reading it once let workspace B act with
        # workspace A's PAT). Kasal itself never writes one there.
        renew: Optional[Renewer] = None
        if not pat_token:
            pat_token, renew = local_dev_credential()

        if pat_token:
            return AuthContext(
                token=pat_token,
                workspace_url=workspace_url,
                auth_method="pat",
                user_identity=None,
                renew=renew,
            )
        elif not skip_db_auth:
            logger.debug("[AUTH] Priority 3: No PAT token available")

        # No authentication method available — this is normal when Databricks
        # auth has not been configured.  Logged at DEBUG to avoid polluting
        # production logs (MLflow status is polled every few seconds).
        logger.debug(
            "No authentication method available. "
            "Configure OBO, SPN, or PAT to enable Databricks features."
        )
        return None

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"Error getting auth context: {e}")
        return None


def is_scope_error(error: Exception) -> bool:
    """
    Check if an error is due to missing OAuth scopes.

    OBO tokens may lack required scopes for certain operations (e.g., volume creation).
    PAT tokens inherit full user permissions and don't have scope limitations.

    Args:
        error: Exception to check

    Returns:
        True if error is due to missing OAuth scopes
    """
    error_str = str(error).lower()
    return any(
        phrase in error_str
        for phrase in [
            "does not have required scopes",
            "required scopes",
            "insufficient scopes",
            "missing scopes",
        ]
    )


async def get_workspace_client(
    user_token: Optional[str] = None,
    group_id: Optional[str] = None,
) -> Optional[WorkspaceClient]:
    """
    Get a Databricks WorkspaceClient with appropriate authentication.

    This is a convenience wrapper around get_auth_context().get_workspace_client()

    Unified Authentication Priority Chain (applies to ALL services):
    1. OBO (On-Behalf-Of) - User token from request headers (if provided)
    2. SPN (Service Principal) - OAuth with client credentials, when configured
    3. PAT (Personal Access Token) - From API Keys Service with group_id, only
       when no service principal is configured

    Args:
        user_token: Optional user access token for OBO authentication.
                   If None, skips OBO and uses SPN, then PAT (service-level auth).
        group_id: Optional group_id for PAT lookup. Useful for background
                 threads where UserContext is not available.

    Returns:
        Optional[WorkspaceClient]: Configured workspace client

    Examples:
        # With OBO (user-specific operations)
        client = await get_workspace_client(user_token=user_token)

        # Service-level (no OBO, uses SPN, then PAT)
        client = await get_workspace_client(user_token=None)

        # Background thread with explicit group_id for PAT lookup
        client = await get_workspace_client(user_token=None, group_id="my_group")
    """
    try:
        # Get authentication context using unified chain
        auth = await get_auth_context(user_token=user_token, group_id=group_id)
        if not auth:
            logger.error("Failed to get authentication context")
            return None

        # Return WorkspaceClient from auth context
        return auth.get_workspace_client()

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"Error creating workspace client: {e}")
        return None


async def get_workspace_client_with_fallback(
    user_token: Optional[str] = None, operation_name: str = "operation"
) -> tuple[Optional[WorkspaceClient], Optional[str]]:
    """
    Get a Databricks WorkspaceClient with automatic PAT fallback capability.

    Returns both the client and the user_token to use. If OBO is attempted,
    the caller should catch scope errors and call this again with force_pat=True.

    This is used by operations that may require scopes not available in OBO tokens
    (e.g., volume operations, catalog management).

    Args:
        user_token: Optional user access token for OBO authentication
        operation_name: Name of operation for logging

    Returns:
        Tuple of (WorkspaceClient, effective_user_token) where effective_user_token
        is the token that should be passed to retry if scope errors occur
    """
    try:
        auth = await get_auth_context(user_token=user_token)
        if not auth:
            logger.error(f"[{operation_name}] Failed to get authentication context")
            return None, None

        client = auth.get_workspace_client()

        # Return the client and the user_token for potential retry
        # If auth is OBO, return the user_token so caller knows to retry with None
        # If auth is SPN/PAT, return None to indicate no retry needed
        effective_token = user_token if auth.auth_method == "obo" else None

        return client, effective_token

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"[{operation_name}] Error creating workspace client: {e}")
        return None, None


async def get_current_databricks_user(
    user_token: Optional[str] = None,
) -> Tuple[Optional[str], Optional[str]]:
    """
    Get the current Databricks user identity (email or service principal ID).
    This centralizes the logic for determining the authenticated user.

    Args:
        user_token: Optional user access token for OBO authentication

    Returns:
        Tuple[Optional[str], Optional[str]]: (user_identity, error_message)
        The user_identity will be the email for users or application_id for service principals
    """
    workspace_client = await get_workspace_client(user_token=user_token)
    if not workspace_client:
        return None, "Failed to create workspace client"
    try:
        current_user = workspace_client.current_user.me()
    except SDK_CALL_ERRORS as e:
        logger.warning("Error getting current user identity: %s", e)
        return None, f"Failed to get current user: {e}"
    if not current_user:
        return None, "current_user.me() returned None"
    return _identity_of(current_user)


def _identity_of(current_user: object) -> Tuple[Optional[str], Optional[str]]:
    """A user's email, else a service principal's application id, else the display name."""
    for attribute, kind in (
        ("user_name", "Databricks user"),
        ("applicationId", "Databricks service principal"),
        ("display_name", "display name as identity"),
    ):
        value = getattr(current_user, attribute, None)
        if isinstance(value, str) and value:
            logger.info("Identified %s: %s", kind, value)
            return value, None
    return None, "Could not determine user identity from current_user object"


def _sse_headers() -> Dict[str, str]:
    """The headers an SSE endpoint needs on top of the credential."""
    return {"Content-Type": "application/json", **SSE_HEADERS}


def _mcp_bearer(token: Optional[str], include_sse_headers: bool) -> Dict[str, str]:
    """A Bearer header for an MCP server, plus the SSE headers when asked for."""
    headers = {"Authorization": f"Bearer {token}"}
    if include_sse_headers:
        headers.update(_sse_headers())
    return headers


async def get_mcp_auth_headers(
    mcp_server_url: str,
    user_token: Optional[str] = None,
    api_key: Optional[str] = None,
    include_sse_headers: bool = False,
) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
    """
    Get authentication headers for MCP server calls.
    Tries authentication methods in order:
    1. OBO (On-Behalf-Of) using user token
    2. API key from service
    3. Databricks CLI token

    Args:
        mcp_server_url: MCP server URL
        user_token: Optional user access token for OBO
        api_key: Optional API key from the service
        include_sse_headers: Whether to include SSE-specific headers (for SSE endpoints only)

    Returns:
        Tuple[Optional[Dict[str, str]], Optional[str]]: Headers dict and error message if any
    """
    try:
        access_token = None
        if urlparse(mcp_server_url).scheme.lower() != "https":
            if not api_key:
                return None, "Automatic Databricks authentication requires HTTPS"
            # Explicit third-party keys may be used for local HTTP servers.
            # Never try an automatic OBO/CLI credential on that connection.
            user_token = None

        # First try: OBO authentication if user token is provided
        if user_token:
            logger.info("Attempting OBO authentication for MCP")
            try:
                # Initialize DatabricksAuth instance for OBO
                auth = DatabricksAuth()
                auth.set_user_access_token(user_token)
                headers, auth_error = await auth.get_auth_headers(
                    mcp_server_url=mcp_server_url
                )

                # If OBO authentication succeeded, use those headers
                if headers and not auth_error:
                    # The SSE headers only when asked for (SSE endpoints), and
                    # never over ones the chain already set.
                    if include_sse_headers:
                        headers = {**_sse_headers(), **headers}
                    logger.info("Successfully using OBO authentication for MCP")
                    return headers, None
                else:
                    logger.warning(f"OBO authentication failed: {auth_error}")
                    # Continue to next authentication method
            except AuthStoreNotRegistered:
                raise
            except Exception as obo_error:
                logger.warning(f"Error in OBO authentication: {obo_error}")
                # Continue to next authentication method

        # Second try: API key from service if provided
        if api_key:
            logger.info("Using API key authentication for MCP")
            return _mcp_bearer(api_key, include_sse_headers), None

        # Third try: Get token from Databricks CLI
        logger.info("Falling back to Databricks CLI authentication for MCP")
        access_token, error = await get_mcp_access_token()
        if error:
            return None, error

        return _mcp_bearer(access_token, include_sse_headers), None

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"Error getting MCP auth headers: {e}")
        return None, str(e)
