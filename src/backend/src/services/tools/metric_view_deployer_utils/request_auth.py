"""Headers for a SQL Statement API request, signed in again for that request.

A headless run outlasts the token it started with: a CLI profile's OAuth token
lasts about an hour. Headers captured once at the start then fail with
``Invalid Token`` late in the run. The deployer and the reconciliation therefore
pass a callable that signs in again for each request. The SDK behind the sign-in
hands back its cached token until it nears expiry, and a fresh one after that.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Optional, Union

if TYPE_CHECKING:
    from src.utils.databricks_auth import AuthContext

# A fixed header dict (PAT, service principal, tests) or a callable that gives
# the headers of one request.
HeaderSource = Union[dict, Callable[[], dict]]


class SignInError(RuntimeError):
    """A request could not be signed for: the sign-in failed or moved workspace."""


def headers_now(headers: HeaderSource) -> dict:
    """The headers for one request: the dict as it is, or the callable's fresh ones."""
    return headers() if callable(headers) else headers


def signed_headers(
    authenticate: Callable[[], Optional["AuthContext"]], workspace_url: str
) -> dict:
    """The headers of one request, from a sign-in asked for now.

    The workspace must be the one the session was opened for: a sign-in that now
    names another host is refused, as it is at the start. The sign-in's own error
    text is not carried out, because it can quote a credential.
    """
    from src.utils.telemetry import KasalProduct, get_user_agent_header

    try:
        auth = authenticate()
    except Exception as error:  # noqa: BLE001 — sign-in errors vary; text kept out
        raise SignInError(f"Authentication error ({type(error).__name__})") from None
    if not auth:
        raise SignInError("Authentication failed")
    if (auth.workspace_url or "").rstrip("/") != workspace_url:
        raise SignInError("Authentication moved to another workspace")
    headers = auth.get_headers()
    headers.update(get_user_agent_header(KasalProduct.POWERBI))
    return headers
