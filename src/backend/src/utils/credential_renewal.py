"""Bearer tokens asked again for each use, without the database or an event loop.

A headless run can outlast the token it started with: a CLI profile's OAuth token
lasts about an hour. A renewable credential is therefore asked for again on each
use, through its own SDK credential provider, which returns its cached token until
it nears expiry and a fresh one after that. A PAT or an OBO token is static and is
sent as it is.

Why this module never touches the database or an event loop. The sign-in that
decides WHICH credential applies (a group's PAT is read from the database) runs
once, when the run opens. A renewal only calls the SDK. The database connection is
shared by every event loop in the process (SQLite runs on one StaticPool
connection), and SQLAlchemy guards that connection with an ``asyncio.Lock``
(``_execute_mutex`` in ``sqlalchemy/connectors/asyncio.py``, created per adapted
connection). That lock binds to the first loop that has to wait on it: a second
loop then raises "bound to a different event loop", and a release from another
thread never wakes a loop that is waiting on it, so the waiter sleeps forever.

Each renewal runs on a daemon thread with a timeout, so a provider that stalls
fails one request cleanly instead of blocking the run.
"""

from __future__ import annotations

import threading
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FuturesTimeoutError
from typing import TYPE_CHECKING, Callable, Dict, Tuple, TypeVar

if TYPE_CHECKING:
    from databricks.sdk.core import Config

    from src.utils.databricks_auth import AuthContext

RENEW_TIMEOUT_SECONDS = 20.0

#: ``renewer(force) -> token``; ``force`` asks for a fresh sign-in, not the cache.
Renewer = Callable[[bool], str]

_T = TypeVar("_T")


class RenewalError(RuntimeError):
    """The credential could not be renewed. The message names the failure, never the credential."""


def run_bounded(fn: Callable[[], _T], timeout: float) -> _T:
    """``fn()`` on a daemon thread, waited for at most ``timeout`` seconds.

    A call that does not finish in time raises ``RenewalError``; the thread is left
    to end on its own, and nothing joins it.
    """
    outcome: "Future[_T]" = Future()

    def work() -> None:
        try:
            outcome.set_result(fn())
        except BaseException as error:  # noqa: BLE001 - handed to the caller below
            outcome.set_exception(error)

    threading.Thread(target=work, name="credential-renewal", daemon=True).start()
    try:
        return outcome.result(timeout=timeout)
    except FuturesTimeoutError:
        raise RenewalError(
            f"credential renewal did not finish within {timeout:g}s"
        ) from None


def current_token(auth: "AuthContext", *, force: bool = False) -> str:
    """The bearer token to send now for ``auth``.

    Static for a credential without a renewer. Otherwise the renewer is called
    off-loop with a timeout; any failure is reported without its text.
    """
    renew = auth.renew
    if renew is None:
        return auth.token
    try:
        token = run_bounded(lambda: renew(force), RENEW_TIMEOUT_SECONDS)
    except RenewalError:
        raise
    except Exception as error:  # noqa: BLE001 - provider errors vary; text kept out
        raise RenewalError(
            f"credential renewal failed ({type(error).__name__})"
        ) from None
    if not token:
        raise RenewalError("credential renewal gave no token")
    return token


def bearer_headers(auth: "AuthContext", *, force: bool = False) -> dict:
    """``auth``'s headers with the bearer token asked for now (see ``current_token``)."""
    headers = auth.get_headers()
    headers["Authorization"] = f"Bearer {current_token(auth, force=force)}"
    return headers


_sp_lock = threading.Lock()
_sp_configs: Dict[Tuple[str, str], "Config"] = {}


def service_principal_renewer(host: str, client_id: str, client_secret: str) -> Renewer:
    """A renewer for a service principal's OAuth token, through the SDK's client-credentials flow.

    The SDK caches the token inside its ``Config`` and renews it near expiry;
    ``force`` replaces the ``Config``.
    """
    key = (host, client_id)

    def renew(force: bool) -> str:
        from databricks.sdk.core import Config

        with _sp_lock:
            config = _sp_configs.get(key)
            if config is None or force:
                config = Config(
                    host=host,
                    client_id=client_id,
                    client_secret=client_secret,
                    auth_type="oauth-m2m",
                )
                _sp_configs[key] = config
        try:
            header = config.authenticate().get("Authorization", "")
        except Exception as error:  # noqa: BLE001 - the SDK raises many types
            raise RenewalError(
                f"the service principal could not sign in ({type(error).__name__})"
            ) from None
        if not header.startswith("Bearer "):
            raise RenewalError("the service principal gives no bearer token")
        return str(header.removeprefix("Bearer "))

    return renew
