"""Step 1 of the auth chain: the request user's own token (OBO), validated once.

``get_auth_context`` (``utils/databricks_auth.py``) calls ``obo_context`` first. The
token is checked with a SCIM ``Me`` call, run in a worker thread because the SDK
is synchronous (PERF-006), and the identity is cached by token hash
(``auth_caches``) so each token is checked once.
"""

import asyncio
import hashlib
import logging
from typing import Optional

from databricks.sdk import WorkspaceClient

from src.utils.auth_caches import _obo_cache_get, _obo_cache_put
from src.utils.auth_context import AuthContext

logger = logging.getLogger(__name__)

#: What a Databricks SDK call raises, here for a token it cannot use: ValueError
#: for its configuration, OSError for the call (DatabricksError, requests errors
#: and timeouts are all OSError).
SDK_CALL_ERRORS = (ValueError, OSError)


def _validate_obo_token(workspace_url: str, user_token: str) -> Optional[str]:
    """The user name (or application id) the workspace reports for ``user_token``."""
    # auth_type="pat" pins token auth explicitly so SPN env vars can't hijack the
    # client — no os.environ mutation needed (which raced across threads).
    client = WorkspaceClient(host=workspace_url, token=user_token, auth_type="pat")
    current_user = client.current_user.me()
    identity: Optional[str] = getattr(current_user, "user_name", None) or getattr(
        current_user, "application_id", None
    )
    return identity


def _obo(user_token: str, workspace_url: str, identity: Optional[str]) -> AuthContext:
    return AuthContext(
        token=user_token,
        workspace_url=workspace_url,
        auth_method="obo",
        user_identity=identity,
    )


async def obo_context(user_token: str, workspace_url: str) -> Optional[AuthContext]:
    """The OBO context for ``user_token``; None when the workspace does not accept it.

    None means the chain goes on to the service principal and the PAT.
    """
    logger.debug("[AUTH] Priority 1: Attempting OBO authentication with user token")
    token_hash = hashlib.sha256(user_token.encode()).hexdigest()
    cached = _obo_cache_get(token_hash)
    if cached is not None:
        logger.debug("[AUTH] Priority 1: ✓ OBO validation cache hit")
        return _obo(user_token, workspace_url, cached[0])
    try:
        user_identity = await asyncio.to_thread(
            _validate_obo_token, workspace_url, user_token
        )
    except SDK_CALL_ERRORS as e:
        logger.warning("[AUTH] Priority 1: ✗ OBO authentication failed: %s", e)
        logger.debug("[AUTH] Falling back to SPN/PAT authentication")
        return None
    _obo_cache_put(token_hash, user_identity)
    logger.info(
        "[AUTH] Priority 1: ✓ OBO authentication successful for user: %s",
        user_identity,
    )
    return _obo(user_token, workspace_url, user_identity)
