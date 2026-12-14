"""Headers for a SQL Statement API request, from the credential the run opened with.

A headless run outlasts the token it started with: a CLI profile's OAuth token
lasts about an hour. The run signs in ONCE when it opens (on the database, which
decides which credential applies). Each request then asks the credential for its
token again through ``credential_renewal``: a CLI profile or service principal
renews from its SDK, and a PAT or OBO token is sent as it is. No request touches
the database or an event loop, so a tool that runs on a worker thread cannot
deadlock on the shared database connection (see ``credential_renewal``).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Union

from src.utils.credential_renewal import RenewalError, bearer_headers

if TYPE_CHECKING:
    from src.utils.databricks_auth import AuthContext

# A fixed header dict (tests) or a callable that gives the headers of one request.
HeaderSource = Union[dict, Callable[[], dict]]


class SignInError(RuntimeError):
    """A request could not be signed for: the credential could not be renewed."""


class RequestAuth:
    """Callable that gives the headers of one request of one run."""

    def __init__(self, auth: "AuthContext") -> None:
        self._auth = auth

    def __call__(self) -> dict:
        return self.headers()

    def headers(self, *, force: bool = False) -> dict:
        """The headers for one request; ``force`` asks the credential for a fresh token."""
        from src.utils.telemetry import KasalProduct, get_user_agent_header

        try:
            headers = bearer_headers(self._auth, force=force)
        except RenewalError as error:
            raise SignInError(str(error)) from None
        headers.update(get_user_agent_header(KasalProduct.POWERBI))
        return headers


def headers_now(headers: HeaderSource) -> dict:
    """The headers for one request: the dict as it is, or the callable's fresh ones."""
    return headers() if callable(headers) else headers
