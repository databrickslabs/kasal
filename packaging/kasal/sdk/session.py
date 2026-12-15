"""Opening Kasal for a command: in-process or a deployed server, and SIGTERM.

``open_client`` gives the client a command talks to, as the settings name it,
together with the credentials used to reach it (so that an error that quotes
one is scrubbed like any other). ``terminate_cancels`` makes a cancelled CI
job end like Ctrl-C: the run in flight is asked to stop.
"""

import asyncio
import signal
from contextlib import asynccontextmanager, contextmanager
from typing import Any, AsyncIterator, Callable, Iterator, Sequence

from kasal.sdk.client import KasalClient
from kasal.sdk.settings import Settings, is_secret_key

__all__ = ["open_client", "terminate_cancels"]

Emit = Callable[[str], None]


@contextmanager
def terminate_cancels() -> Iterator[None]:
    """Treat SIGTERM (a cancelled CI job) like Ctrl-C: cancel the running task.

    Without it the process dies where it stands and the server-side run keeps
    going with nobody waiting for it.
    """
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    installed = False
    if task is not None:
        try:
            loop.add_signal_handler(signal.SIGTERM, task.cancel)
            installed = True
        except (NotImplementedError, RuntimeError, ValueError):
            pass  # not the main thread, or a platform without signal handlers
    try:
        yield
    finally:
        if installed:
            loop.remove_signal_handler(signal.SIGTERM)


@asynccontextmanager
async def open_client(
    settings: Settings, emit: Emit, quiet: bool, allow_hosts: Sequence[str]
) -> AsyncIterator[tuple[KasalClient, list[str]]]:
    """Kasal as the settings name it, and the credentials used to reach it.

    The list is filled as the sign-in is used: a deployed server's bearer token
    is only known once a request carried it.
    """
    # Imported here: the in-process transport pulls in the whole backend, which
    # a run against a fake or remote client must not need.
    from kasal.sdk import transport

    # `auth: env` names no profile anywhere: the SDK's own credential chain
    # (a service principal in DATABRICKS_* variables, in CI) is used as it is.
    signs_in_with_profile = settings.databricks.auth == "profile"
    own: list[str] = []
    # Nothing is announced until the transport has opened: a run that exits with
    # code 2 (a profile that does not load, a data folder in use) started nothing.
    if settings.server.url:
        async with transport.remote_app(
            settings.server.url,
            profile=settings.databricks.profile if signs_in_with_profile else None,
            allow_hosts=tuple(allow_hosts),
        ) as http:
            emit(f"connecting to {settings.server.url}")
            _remember_bearer(http, own)
            yield KasalClient(http), own
        return
    extra_env: dict[str, str] = {}
    if signs_in_with_profile:
        # A network call (the token of the profile): off the event loop.
        extra_env = await asyncio.to_thread(
            transport.databricks_env, settings.databricks.profile
        )
    own.extend(value for name, value in extra_env.items() if is_secret_key(name))
    async with transport.local_app(
        settings.server.data_dir, extra_env=extra_env, quiet=quiet
    ) as http:
        emit(f"starting Kasal in-process (data in {settings.server.data_dir})")
        yield KasalClient(http), own


def _remember_bearer(http: Any, found: list[str]) -> None:
    """Note each bearer token the client sends, so an error that quotes it is
    scrubbed like any other credential. The token is renewed during a long run,
    hence a hook on every request and not one read at the start."""
    hooks = getattr(http, "event_hooks", None)
    if not isinstance(hooks, dict):
        return  # not an httpx client (a stand-in): nothing to observe

    async def note(request: Any) -> None:
        scheme, _, token = str(request.headers.get("Authorization", "")).partition(" ")
        if scheme.lower() == "bearer" and token.strip() and token not in found:
            found.append(token.strip())

    hooks.setdefault("request", []).append(note)
