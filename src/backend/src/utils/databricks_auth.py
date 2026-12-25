"""
Databricks Authentication Utilities

This module provides a unified authentication layer for Databricks API interactions,
supporting multiple authentication methods with intelligent fallback mechanisms.

## Supported Authentication Methods

1. **OBO (On-Behalf-Of) Authentication**
   - Uses user access tokens from X-Forwarded-Access-Token header
   - Enables requests to execute with the authenticated user's identity
   - Best for user-specific operations (e.g., knowledge search, file access)

2. **Service Principal OAuth (Client Credentials Flow)**
   - The app's own identity: OAuth 2.0 client credentials using client_id and client_secret
   - Automatic token refresh with expiration tracking
   - Requires DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET environment variables
   - In Databricks Apps the platform injects these, so this is the app identity

3. **PAT (Personal Access Token) Authentication**
   - Traditional token-based authentication
   - Tokens stored encrypted in database via API Keys Service
   - Scoped to workspace (group_id) for multi-tenant isolation
   - Used only when no service principal is configured (local dev, non-Apps installs)
   - A PAT is one person's privileges, so it never stands in for the app identity

## Unified Authentication Priority Chain

**ALL services use the same priority chain: OBO → SPN → PAT.**

1. **OBO** (user_token parameter from request headers)
   - If user_token is provided, tries OBO first
   - If user_token is None, skips OBO

2. **SPN** (Service Principal OAuth)
   - Used with no user token when DATABRICKS_CLIENT_ID/SECRET are configured
   - If the service principal token cannot be obtained, the call fails: the chain
     does not fall back to a stored PAT

3. **PAT** (from API Keys Service with group_id)
   - Reached only when no service principal is configured
   - Loaded from database using API Keys Service
   - Scoped to workspace (group_id) for multi-tenant isolation
   - Looks for keys: DATABRICKS_TOKEN or DATABRICKS_API_KEY
   - Then, local dev only (never inside Databricks Apps), a PAT exported in the
     shell or a CLI profile (see ``local_dev_credential``)

**SECURITY NOTE**: PAT tokens are ONLY retrieved from database with group_id filtering for multi-tenant isolation.
Inside Databricks Apps no environment variable is read as a PAT.

## Key Classes

### DatabricksAuth
Main authentication class that manages credentials and provides authentication headers.

Key features:
- Lazy configuration loading from database and environment
- Token validation and automatic refresh
- Environment variable management for SDK compatibility
- Support for multiple authentication methods with fallback

### Key Functions (Unified API)

**PRIMARY FUNCTIONS (Use These)**:
- `get_auth_context()`: **UNIFIED** authentication - returns AuthContext with token, headers, environment
- `get_workspace_client()`: Get configured WorkspaceClient (wrapper around get_auth_context())

**LEGACY FUNCTIONS (Being Deprecated)**:
- `get_databricks_auth_headers()`: Get auth headers for API calls (use get_auth_context().get_headers() instead)
- `get_mcp_auth_headers()`: Get auth headers for MCP server calls (use get_auth_context().get_mcp_headers() instead)

**UTILITY FUNCTIONS**:
- `validate_databricks_connection()`: Validate current authentication setup
- `extract_user_token_from_request()`: Extract OBO token from request headers
- `get_current_databricks_user()`: Get current user identity

## Usage Examples

### RECOMMENDED: Unified API (get_auth_context)

#### Basic REST API Calls
```python
from src.utils.databricks_auth import get_auth_context

# Get authentication context (OBO → SPN → PAT priority)
auth = await get_auth_context(user_token=user_token)
if not auth:
    raise AuthenticationError("No authentication available")

# Use headers for REST API calls
headers = auth.get_headers()
response = requests.get(f"{auth.workspace_url}/api/2.0/clusters/list", headers=headers)

# Access token directly if needed
token = auth.token
```

#### WorkspaceClient Usage
```python
from src.utils.databricks_auth import get_workspace_client

# With OBO (user-specific operations)
client = await get_workspace_client(user_token=user_token)

# Service-level (no OBO, uses SPN, then PAT)
# Example: MLflow, background jobs, system operations
client = await get_workspace_client(user_token=None)
```

#### liteLLM Integration (Thread-Safe, No Race Conditions)
```python
from src.utils.databricks_auth import get_auth_context
import litellm

# Get auth context
auth = await get_auth_context(user_token=user_token)
params = auth.get_litellm_params()

# Pass parameters directly (thread-safe)
response = litellm.completion(
    model="databricks/model-name",
    messages=[...],
    api_key=params["api_key"],
    api_base=params["api_base"]
)
```

#### MCP Server Integration
```python
from src.utils.databricks_auth import get_auth_context

# Get auth context
auth = await get_auth_context(user_token=user_token)

# Get headers with SSE support for MCP servers
headers = auth.get_mcp_headers(include_sse=True)

# Use headers for MCP server calls
response = requests.post(mcp_url, headers=headers, json=payload)
```

### DEPRECATED: Legacy Functions (Migration Guide)

#### OLD: get_databricks_auth_headers() → NEW: get_auth_context()
```python
# OLD (still works but deprecated)
headers, error = await get_databricks_auth_headers(user_token=user_token)

# NEW (recommended)
auth = await get_auth_context(user_token=user_token)
headers = auth.get_headers()
```

`setup_environment_variables()` has been DELETED: it wrote a token into the
process environment, which every workspace shares. Use get_auth_context() and
pass `auth.get_litellm_params()` / `auth.get_headers()` explicitly.

## Token Management

### Service Principal Token Caching
- Tokens are cached with expiration tracking
- Automatic refresh 5 minutes before expiration (configurable buffer)
- Manual refresh available via `_refresh_service_token()`

### Environment Variable Cleanup
- Temporary cleanup during WorkspaceClient creation to avoid SDK conflicts
- Automatic restoration after client creation
- Critical for preventing "more than one authorization method" errors

## Configuration Sources

1. **Database** (via DatabricksService and ApiKeysService)
   - Workspace URL from databricks_config table
   - Encrypted PAT tokens from api_keys table (REQUIRED: scoped to group_id)

2. **Environment Variables** (Service Principal ONLY)
   - DATABRICKS_HOST: Workspace URL
   - DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET: OAuth credentials for Service Principal
   - **SECURITY**: DATABRICKS_TOKEN and DATABRICKS_API_KEY environment variables are NOT used

3. **Databricks SDK Auto-detection** (Workspace URL only)
   - ~/.databrickscfg profiles
   - Azure CLI authentication
   - Environment-based discovery

## Error Handling

All authentication methods return tuples of (result, error_message):
- Success: (result, None)
- Failure: (None, error_message)

This pattern allows graceful fallback and clear error reporting.

## Dependencies

- databricks.sdk: Official Databricks SDK for Python
- requests: HTTP client for manual OAuth flows
- Database services: DatabricksService, ApiKeysService
- Encryption: EncryptionUtils for secure token storage
"""

import asyncio
import hashlib
import logging
import os
import time
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

import httpx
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
from src.utils.auth_caches import (
    _obo_cache_get,
    _obo_cache_put,
    _pat_cache_get,
    _pat_cache_put,
)
from src.utils.auth_caches import invalidate_pat_cache as invalidate_pat_cache
from src.utils.auth_context import AuthContext, Renewer
from src.utils.auth_resolution import _RESOLVING_AUTH as _RESOLVING_AUTH
from src.utils.auth_store import AuthStoreNotRegistered, auth_store
from src.utils.credential_renewal import service_principal_renewer
from src.utils.databricks_mcp_cli import get_mcp_access_token
from src.utils.run_credential import current_primed_credential, record_primed_credential

logger = logging.getLogger(__name__)
_OptStr = Optional[str]
PRIME_TIMEOUT_SECONDS = 60.0


class DatabricksAuth:
    """Enhanced Databricks authentication class supporting PAT and OAuth OBO."""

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
            client_id = os.environ.get("DATABRICKS_CLIENT_ID")
            client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET")
            databricks_host = os.environ.get("DATABRICKS_HOST")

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

    def _is_service_token_expired(self) -> bool:
        """Check if the cached service principal token is expired or about to expire."""
        if not self._service_token or not self._service_token_fetched_at:
            return True

        elapsed = time.time() - self._service_token_fetched_at
        # Consider token expired if it's within the refresh buffer of actual expiration
        return elapsed >= (self._service_token_expires_in - self._token_refresh_buffer)

    async def _refresh_service_token(self) -> Optional[str]:
        """Refresh the service principal OAuth token."""
        logger.info("Refreshing service principal OAuth token")
        try:
            # Get a new token using the service principal credentials
            new_token = await self._get_service_principal_token()
            if new_token:
                self._service_token = new_token
                import time

                self._service_token_fetched_at = time.time()
                logger.info("Service principal token refreshed successfully")
                return new_token
            else:
                logger.debug("Failed to refresh service principal token")
                return None
        except Exception as e:
            logger.error(f"Error refreshing service principal token: {e}")
            return None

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

    async def _get_unified_auth_headers(
        self, mcp_server_url: Optional[str] = None, user_token: Optional[str] = None
    ) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
        """
        Get authentication headers using unified fallback chain.
        Tries in order: OBO (user token) → SPN (service principal) → PAT
        """
        try:
            # Method 1: OBO — this call's token, else one set on a private instance
            obo_token = user_token or self._user_access_token
            if obo_token:
                logger.info("Using OBO authentication with user access token")
                return self._create_bearer_headers(obo_token, mcp_server_url)

            # Method 2: Try SPN (Service Principal) with OAuth
            if self._client_id and self._client_secret:
                logger.info("Using service principal OAuth authentication")
                # Check if cached service token is expired
                if self._is_service_token_expired():
                    logger.info("Service token expired or not cached, refreshing...")
                    token = await self._refresh_service_token()
                    if token:
                        return self._create_bearer_headers(token, mcp_server_url)
                    # Fail closed: a configured app identity never falls back to a PAT
                    logger.warning("Failed to obtain service principal OAuth token")
                    return None, "Service principal token unavailable"
                elif self._service_token:  # always set when not expired
                    logger.info("Using cached service principal OAuth token")
                    return self._create_bearer_headers(
                        self._service_token, mcp_server_url
                    )

            # Method 3: Try PAT (Personal Access Token), only without an app identity
            if self._api_token:
                logger.info("Using PAT authentication")
                # Validate token before using
                if await self._validate_token():
                    return self._create_bearer_headers(self._api_token, mcp_server_url)
                else:
                    logger.warning("PAT validation failed, trying next auth method")

            # No authentication method available — this is expected when
            # Databricks auth has not been configured yet; not an error.
            logger.debug("No authentication method available (tried OBO, SPN, PAT)")
            return None, "No Databricks authentication method available"

        except AuthStoreNotRegistered:
            raise
        except Exception as e:
            logger.error(f"Error in unified auth: {e}")
            return None, str(e)

    def _create_bearer_headers(
        self, token: str, mcp_server_url: Optional[str] = None
    ) -> Tuple[Dict[str, str], None]:
        """Create Bearer token headers with optional MCP server headers."""
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

        # Add SSE headers if it's an MCP server request
        if mcp_server_url:
            headers.update(
                {
                    "Accept": "text/event-stream",
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                }
            )

        return headers, None

    async def _get_service_principal_token(self) -> Optional[str]:
        """Get OAuth token for service principal using client credentials flow."""
        try:
            if not self._client_id or not self._client_secret:
                logger.error(
                    "Missing client credentials for service principal authentication"
                )
                return None

            # Use Databricks SDK for OAuth token
            # SDK's Config.authenticate() returns a callable that produces a headers dict
            # e.g. {"Authorization": "Bearer <token>"}
            try:
                # auth_type="oauth-m2m" pins the SP credentials explicitly, so
                # the PAT that may also be in the env is ignored without
                # stripping it (a strip here raced every other thread — #8).
                w = WorkspaceClient(
                    host=self._workspace_host,
                    client_id=self._client_id,
                    client_secret=self._client_secret,
                    auth_type="oauth-m2m",
                )
                headers = w.config.authenticate()

                auth_header = (
                    headers.get("Authorization", "")
                    if isinstance(headers, dict)
                    else ""
                )
                if auth_header.startswith("Bearer "):
                    token = auth_header[len("Bearer ") :]
                    import time

                    self._service_token = token
                    self._service_token_fetched_at = time.time()
                    logger.info(
                        "Successfully obtained service principal OAuth token via SDK"
                    )
                    return token
                else:
                    logger.debug(
                        f"Unexpected auth header format from SDK: {auth_header[:20] if auth_header else '(empty)'}"
                    )
                    # Fall through to manual flow

            except Exception as sdk_error:
                logger.debug(f"SDK OAuth failed, trying manual approach: {sdk_error}")

            # Manual OAuth client credentials flow as fallback
            return await self._manual_oauth_flow()

        except Exception as e:
            logger.error(f"Error getting service principal token: {e}")
            return None

    async def _manual_oauth_flow(self) -> Optional[str]:
        """Manual OAuth client credentials flow for service principal."""
        try:
            if not (self._workspace_host and self._client_id and self._client_secret):
                logger.error("No workspace host / SPN credentials available for OAuth")
                return None

            # OAuth token endpoint
            token_url = f"{self._workspace_host}/oidc/v1/token"

            # Prepare the request
            auth = (self._client_id, self._client_secret)
            # Granular OIDC scopes for the service principal's OWN token; not the
            # app's consent-screen user_api_scopes (manifest.yaml), used for OBO.
            scopes = [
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
            ]
            data = {"grant_type": "client_credentials", "scope": " ".join(scopes)}

            headers = {"Content-Type": "application/x-www-form-urlencoded"}

            # Make the token request
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    token_url,
                    auth=auth,
                    data=data,
                    headers=headers,
                )

            if response.status_code == 200:
                token_data = response.json()
                access_token: Optional[str] = token_data.get("access_token")
                if access_token:
                    self._service_token = access_token
                    self._service_token_fetched_at = time.time()
                    # Get expires_in from response, default to 3600 (1 hour)
                    self._service_token_expires_in = token_data.get("expires_in", 3600)
                    logger.info(
                        f"Successfully obtained OAuth token via manual flow (expires in {self._service_token_expires_in}s)"
                    )
                    return access_token
                else:
                    logger.error("No access token in OAuth response")
                    return None
            else:
                logger.error(
                    f"OAuth request failed with status {response.status_code}: {response.text}"
                )
                return None

        except Exception as e:
            logger.error(f"Error in manual OAuth flow: {e}")
            return None

    async def _validate_token(self) -> bool:
        """Validate the API token by making a simple API call."""
        try:
            if not self._api_token or not self._workspace_host:
                return False

            # Simple validation call to get current user
            url = f"{self._workspace_host}/api/2.0/preview/scim/v2/Me"
            headers = {
                "Authorization": f"Bearer {self._api_token}",
                "Content-Type": "application/json",
            }

            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.get(url, headers=headers)

            if response.status_code == 200:
                user_data = response.json()
                username = user_data.get("userName", "Unknown")
                logger.info(f"Token validated for user: {username}")
                return True
            else:
                logger.error(
                    f"Token validation failed with status {response.status_code}"
                )
                return False

        except Exception as e:
            logger.error(f"Error validating token: {e}")
            return False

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


def extract_user_token_from_request(request: Any) -> Optional[str]:
    """
    Extract user access token from request headers for OBO authentication.

    Args:
        request: FastAPI request object or similar with headers

    Returns:
        Optional[str]: User access token if found
    """
    try:
        # Check for X-Forwarded-Access-Token header (Databricks Apps standard)
        if hasattr(request, "headers"):
            token: Optional[str] = request.headers.get("X-Forwarded-Access-Token")
            if token:
                logger.debug(
                    "Found user access token in X-Forwarded-Access-Token header"
                )
                return token

        # Fallback to Authorization header if no forwarded token
        if hasattr(request, "headers"):
            auth_header: Optional[str] = request.headers.get("Authorization")
            if auth_header and auth_header.startswith("Bearer "):
                token = auth_header[7:]  # Remove 'Bearer ' prefix
                logger.debug("Found user access token in Authorization header")
                return token

        return None

    except Exception as e:
        logger.debug(f"Error extracting user token: {e}")
        return None


async def _database_pat(group_id: Optional[str]) -> Optional[str]:
    """Priority 3 of get_auth_context: the PAT from the API keys table.

    The candidate groups are the explicit ``group_id`` or the request's groups,
    primary first. The per-group read is the registered auth store's
    (``services/settings/auth_store.py``). A failed lookup is logged and reads as
    no PAT; an UNREGISTERED store raises instead (fail-closed)."""
    from src.utils.user_context import UserContext

    pat_token = None
    logger.debug(
        "[AUTH] Priority 2: Attempting PAT authentication from API Keys Service"
    )
    try:
        # Build the candidate group_ids to look the PAT up under.
        # Priority: 1. an explicit group_id parameter (background threads);
        #           2. ALL of the request's groups (UserContext), primary
        #              first. A user can belong to several groups and have
        #              their PAT configured under ANY of them, so checking
        #              only primary_group_id silently misses it (the bug
        #              behind "No PAT found with group_id=<primary>").
        candidate_group_ids: list = []
        if group_id:
            candidate_group_ids = [group_id]
        else:
            try:
                group_context = UserContext.get_group_context()
                if group_context is not None:
                    gids = getattr(group_context, "group_ids", None)
                    gids = list(gids) if isinstance(gids, (list, tuple)) else []
                    primary = getattr(group_context, "primary_group_id", None)
                    # Try the primary group first, then the rest.
                    if primary:
                        gids = [primary] + [g for g in gids if g != primary]
                    candidate_group_ids = gids
                    logger.debug(
                        f"[AUTH PAT] Candidate group_ids for PAT lookup: {candidate_group_ids}"
                    )
            except Exception as e:
                logger.debug(
                    f"[AUTH PAT] Could not get group_ids from UserContext: {e}"
                )

        if not candidate_group_ids:
            logger.debug(
                "[AUTH] Priority 2: No group_id available for PAT lookup (neither passed nor from UserContext)"
            )

        for gid in candidate_group_ids:
            cached_pat = _pat_cache_get(gid)
            if cached_pat is not None:
                if cached_pat[0]:
                    pat_token = cached_pat[0]
                    logger.debug(f"[AUTH PAT] ✓ PAT cache hit for group_id={gid}")
                    break
                # Cached negative result for this group — try the next one.
                continue
            logger.debug(
                f"[AUTH PAT] Attempting to load PAT from database with group_id={gid}"
            )
            pat_token = await auth_store().pat_for_group(gid)
            _pat_cache_put(gid, pat_token)
            if pat_token:
                break
            logger.debug(f"[AUTH PAT] No PAT found in database with group_id={gid}")

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"[AUTH PAT] Error during PAT lookup: {e}")
    return pat_token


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

        # Priority 1: Try OBO (On-Behalf-Of) if user token provided
        if user_token:
            logger.debug(
                "[AUTH] Priority 1: Attempting OBO authentication with user token"
            )
            token_hash = hashlib.sha256(user_token.encode()).hexdigest()
            cached = _obo_cache_get(token_hash)
            if cached is not None:
                logger.debug("[AUTH] Priority 1: ✓ OBO validation cache hit")
                return AuthContext(
                    token=user_token,
                    workspace_url=workspace_url,
                    auth_method="obo",
                    user_identity=cached[0],
                )
            try:

                def _validate_obo_token() -> Optional[str]:
                    # auth_type="pat" pins token auth explicitly so SPN env vars
                    # can't hijack the client — no _clean_environment os.environ
                    # mutation needed (which raced across threads).
                    client = WorkspaceClient(
                        host=workspace_url, token=user_token, auth_type="pat"
                    )
                    current_user = client.current_user.me()
                    return getattr(current_user, "user_name", None) or getattr(
                        current_user, "application_id", None
                    )

                # SCIM round trip runs in a worker thread so the event loop
                # is never blocked (PERF-006).
                user_identity = await asyncio.to_thread(_validate_obo_token)
                _obo_cache_put(token_hash, user_identity)
                logger.info(
                    f"[AUTH] Priority 1: ✓ OBO authentication successful for user: {user_identity}"
                )
                return AuthContext(
                    token=user_token,
                    workspace_url=workspace_url,
                    auth_method="obo",
                    user_identity=user_identity,
                )
            except Exception as e:
                logger.warning(f"[AUTH] Priority 1: ✗ OBO authentication failed: {e}")
                logger.debug("[AUTH] Falling back to SPN/PAT authentication")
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
    try:
        # Get or create a workspace client with appropriate authentication
        workspace_client = await get_workspace_client(user_token=user_token)
        if not workspace_client:
            return None, "Failed to create workspace client"

        # Get current user identity
        try:
            current_user = workspace_client.current_user.me()
            if current_user:
                # For regular users, use user_name (email)
                if hasattr(current_user, "user_name") and current_user.user_name:
                    logger.info(f"Identified Databricks user: {current_user.user_name}")
                    return current_user.user_name, None
                # For service principals, use application_id
                elif hasattr(current_user, "applicationId") and (
                    current_user.applicationId
                ):
                    app_id = current_user.applicationId
                    logger.info(f"Identified Databricks service principal: {app_id}")
                    return app_id, None
                # For display name fallback
                elif (
                    hasattr(current_user, "display_name") and current_user.display_name
                ):
                    logger.info(
                        f"Using display name as identity: {current_user.display_name}"
                    )
                    return current_user.display_name, None
                else:
                    return (
                        None,
                        "Could not determine user identity from current_user object",
                    )
            else:
                return None, "current_user.me() returned None"

        except Exception as e:
            logger.error(f"Error getting current user identity: {e}")
            return None, f"Failed to get current user: {str(e)}"

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"Error in get_current_databricks_user: {e}")
        return None, str(e)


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
                    # Only add SSE headers if specifically requested (for SSE endpoints)
                    if include_sse_headers:
                        if "Content-Type" not in headers:
                            headers["Content-Type"] = "application/json"
                        if "Accept" not in headers:
                            headers["Accept"] = "text/event-stream"
                        if "Cache-Control" not in headers:
                            headers["Cache-Control"] = "no-cache"
                        if "Connection" not in headers:
                            headers["Connection"] = "keep-alive"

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
            headers = {"Authorization": f"Bearer {api_key}"}

            # Only add SSE headers if specifically requested
            if include_sse_headers:
                headers.update(
                    {
                        "Content-Type": "application/json",
                        "Accept": "text/event-stream",
                        "Cache-Control": "no-cache",
                        "Connection": "keep-alive",
                    }
                )

            return headers, None

        # Third try: Get token from Databricks CLI
        logger.info("Falling back to Databricks CLI authentication for MCP")
        access_token, error = await get_mcp_access_token()
        if error:
            return None, error

        # Return clean headers by default, add SSE headers only if requested
        headers = {"Authorization": f"Bearer {access_token}"}

        # Only add SSE headers if specifically requested (for SSE endpoints)
        if include_sse_headers:
            headers.update(
                {
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                }
            )

        return headers, None

    except AuthStoreNotRegistered:
        raise
    except Exception as e:
        logger.error(f"Error getting MCP auth headers: {e}")
        return None, str(e)
