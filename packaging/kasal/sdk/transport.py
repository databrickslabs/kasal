"""Where the client's requests go: a deployed Kasal, or the app inside this process.

``local_app`` runs the whole backend in the calling process, with no port and
no UI: it imports the FastAPI app, runs its startup and shutdown, and hands out
an ``httpx`` client wired straight to it. ``remote_app`` hands out the same
kind of client for a Kasal that is already running somewhere.

This is the only module of ``kasal.sdk`` that touches the backend (``src.*``),
and it does so inside ``local_app`` only. Importing ``kasal.sdk`` therefore
costs nothing and works where the backend is not on the path.

**A script that uses ``local_app`` needs a main guard.** A run executes in a
child process started with ``multiprocessing`` *spawn*, which imports the
script's ``__main__`` again. Without ``if __name__ == "__main__":`` the child
boots a second app, and that app's startup cancels the run that started it.
The ``kasal`` command is not affected. ``local_app`` refuses to start inside
such a child and says so, instead of letting the run end without a reason.

**Where the sign-in token goes.** ``remote_app`` sends the workspace token to
the one server it was opened for, and only when that server is on this machine
or was named by the caller (``allow_hosts``). Redirects are not followed and
certificate checks cannot be turned off.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import multiprocessing
import os
import sys
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import IO, Any, AsyncGenerator, AsyncIterator, Iterator, Mapping, Sequence
from urllib.parse import urlsplit

import httpx

LOCAL_BASE_URL = "http://kasal.local"
LOCK_FILE = ".kasal.lock"
KASAL_DATABASE = "kasal.db"
# The four variables local_app decides, whatever the caller's environment says.
OWNED_ENV = ("DATABASE_TYPE", "SQLITE_DB_PATH", "LOG_DIR", "LOCAL_DEV_AUTH")
_REQUEST_TIMEOUT = httpx.Timeout(120.0)
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_IS_WINDOWS = sys.platform == "win32"
_PRIVATE_DIR = 0o700
_PRIVATE_FILE = 0o600

# The database the backend in this process was loaded for. Its settings are
# read once, at import, so one process serves one data directory.
_loaded_database: Path | None = None


class TransportError(RuntimeError):
    """The app could not be started here, or the server cannot be addressed."""


def app_dir() -> Path:
    """The directory that holds the backend's ``src`` package.

    ``kasal/_app`` in an installed wheel; ``<repository>/src/backend`` when the
    package is used from a checkout.
    """
    here = Path(__file__).resolve()
    packaged = here.parents[1] / "_app"
    if (packaged / "src" / "main.py").is_file():
        return packaged
    checkout = here.parents[3] / "src" / "backend"
    if (checkout / "src" / "main.py").is_file():
        return checkout
    raise TransportError(
        "the Kasal backend is not part of this installation "
        f"(looked in {packaged} and {checkout})"
    )


def _workspace_config(profile: str | None) -> Any:
    """The Databricks SDK configuration to sign in with (imported on first use).

    A profile name selects that Databricks CLI profile. ``None`` names no
    profile: the SDK then takes its credentials from the environment (for
    example a service principal in ``DATABRICKS_*`` variables), which is what
    ``databricks.auth: env`` asks for.
    """
    from databricks.sdk.core import Config

    return Config(profile=profile) if profile else Config()


def _sign_in_name(profile: str | None) -> str:
    return (
        f"Databricks profile {profile!r}"
        if profile
        else "the Databricks credentials in the environment"
    )


def _loaded_config(profile: str | None) -> Any:
    try:
        return _workspace_config(profile)
    except (
        Exception
    ) as error:  # noqa: BLE001 - the SDK raises many types; none may carry a credential out
        raise TransportError(
            f"{_sign_in_name(profile)} could not be loaded ({type(error).__name__})"
        ) from None


def _bearer_token(config: Any, profile: str | None) -> str:
    """A current token; the SDK refreshes it when it has expired."""
    try:
        header = config.authenticate().get("Authorization", "")
    except Exception as error:  # noqa: BLE001 - same reason as _loaded_config
        hint = (
            f"run: databricks auth login --profile {profile}"
            if profile
            else "check the DATABRICKS_* variables"
        )
        raise TransportError(
            f"{_sign_in_name(profile)} could not sign in ({type(error).__name__}); {hint}"
        ) from None
    if not header.startswith("Bearer "):
        raise TransportError(f"{_sign_in_name(profile)} gives no bearer token")
    return str(header.removeprefix("Bearer "))


def databricks_env(profile: str) -> dict[str, str]:
    """``DATABRICKS_HOST`` and the name of the CLI profile, for the backend in-process.

    The backend running outside Databricks Apps asks the Databricks SDK for a
    token of this profile each time one is needed (``local_profile_auth`` in
    the backend). No token is returned or stored, so none can go stale: the
    OAuth token of a profile lasts about an hour, and a run that outlasts it
    keeps its access because each use asks the SDK again, which renews it.

    The sign-in is checked here, once, so a profile that cannot sign in fails
    the start instead of the first model call. Pass the result to ``local_app``
    as ``extra_env``.

    Raises:
        TransportError: the profile does not exist or cannot sign in.
    """
    config = _loaded_config(profile)
    host = str(getattr(config, "host", "") or "")
    if not host:
        raise TransportError(f"Databricks profile {profile!r} names no workspace host")
    _bearer_token(config, profile)  # the sign-in check; the token is not kept
    return {"DATABRICKS_HOST": host, "KASAL_LOCAL_PROFILE": profile}


class _ProfileAuth(httpx.Auth):
    """Sets ``Authorization`` on every request to the one server it was made for.

    Asking per request, not once, is what keeps a long run signed in: the SDK
    hands back its cached token until that expires and then a fresh one. A
    request to any other address (an absolute URL passed to the client) is
    refused before the token is read.
    """

    def __init__(self, config: Any, profile: str | None, origin: httpx.URL) -> None:
        self._config = config
        self._profile = profile
        self._origin = (origin.scheme, origin.host, origin.port)

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        target = (request.url.scheme, request.url.host, request.url.port)
        if target != self._origin:
            raise TransportError(
                f"refusing to send the sign-in token to {request.url.host!r}: "
                f"this client is for {self._origin[1]!r} only"
            )
        # The SDK may fetch a fresh token over the network; not on the event loop.
        token = await asyncio.to_thread(_bearer_token, self._config, self._profile)
        request.headers["Authorization"] = f"Bearer {token}"
        yield request


def _host_name(host: str) -> str:
    """A host name in the one form two spellings of it are compared in.

    Lower case, without one trailing dot (``example.com.`` is the same host),
    without the brackets of an IPv6 literal, and an international name in its
    ASCII form: ``bücher.example`` and ``xn--bcher-kva.example`` are one host,
    and a look-alike in another alphabet is a different one. A name that has no
    ASCII form is compared as written, so it can only match itself.
    """
    name = host.strip().lower()
    if name.startswith("[") and name.endswith("]"):
        name = name[1:-1]
    name = name.removesuffix(".")
    if not name or name.isascii():
        return name
    try:
        return name.encode("idna").decode("ascii")
    except UnicodeError:
        return name


_NOT_AN_ADDRESS = (
    "not a server address: write it as https://HOST[:PORT][/PATH] "
    "(http is for localhost only)"
)


def server_address(url: str) -> tuple[str, str]:
    """The address as the client uses it, and its host, when the form is acceptable.

    Accepted: ``https`` (or ``http`` to this machine), a host, no user name or
    password. The address is not echoed in the refusal: it may carry a password.
    """
    try:
        parts = urlsplit(url.strip())
        host = _host_name(parts.hostname or "")
        user, password = parts.username, parts.password
        _ = parts.port  # raises for a port that is not a number
    except ValueError:  # a malformed IPv6 literal, a bad port
        raise TransportError(_NOT_AN_ADDRESS) from None
    if parts.scheme not in ("http", "https") or not host:
        raise TransportError(_NOT_AN_ADDRESS)
    if user is not None or password is not None:
        raise TransportError("the server address may not carry a user name or password")
    if parts.scheme == "http" and host not in _LOCAL_HOSTS:
        raise TransportError(
            "the server address must use https (http is for localhost only)"
        )
    return f"{parts.scheme}://{parts.netloc}{parts.path.rstrip('/')}", host


def _server_address(url: str, allow_hosts: Sequence[str]) -> str:
    """The address as the client uses it, after checking the server may be used.

    The port plays no part in whether a host is allowed. The sign-in hook pins
    scheme, host and port of the address returned here.
    """
    address, host = server_address(url)
    allowed = {_host_name(name) for name in allow_hosts} - {""}
    if not (host in _LOCAL_HOSTS or host in allowed):
        raise TransportError(
            f"{host!r} was not named on the command line, so nothing is sent to it; "
            f"if this is your Kasal server, name it with --allow-host {host}"
        )
    return address


@asynccontextmanager
async def remote_app(
    url: str,
    *,
    profile: str | None,
    allow_hosts: Sequence[str] = (),
) -> AsyncIterator[httpx.AsyncClient]:
    """Yield a client for a deployed Kasal, signed in with Databricks credentials.

    A Kasal deployed as a Databricks App is reached through the Apps proxy,
    which accepts the workspace's OAuth token and passes the user's identity on
    to Kasal. The client therefore sends the token and no identity headers of
    its own.

    ``url`` is used only when its host is this machine or is listed in
    ``allow_hosts``, compared exactly. A settings file is easy to share, and
    the requests carry more than the token: the tool settings of an imported
    crew hold the credentials the settings file refers to. No domain is
    trusted by its name, because anyone can deploy an app under a Databricks
    Apps address. Redirects are not followed, so neither can travel to a
    second address, and certificates are always verified.

    Args:
        url: Base address of the server; a path prefix is kept.
        profile: Databricks CLI profile to sign in with. ``None`` names no
            profile and uses the credentials in the environment.
        allow_hosts: The host names a server may have, as the person running
            the command named them (``kasal run --allow-host``).

    Raises:
        TransportError: the address is not ``https`` (plain ``http`` is allowed
            for localhost only), its host is not allowed, or the credentials
            cannot be loaded.
    """
    address = _server_address(url, allow_hosts)
    config = _loaded_config(profile)
    async with httpx.AsyncClient(
        base_url=address,
        auth=_ProfileAuth(config, profile, httpx.URL(address)),
        timeout=_REQUEST_TIMEOUT,
        follow_redirects=False,
        verify=True,
    ) as client:
        yield client


def _lock(handle: IO[str]) -> None:
    """Take the exclusive lock without waiting; ``OSError`` when it is held."""
    if _IS_WINDOWS:
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined,unused-ignore]
    else:
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def _exclusive(data_dir: Path) -> Iterator[None]:
    """Hold the data directory for this process.

    The app's startup cancels every run its database lists as running. Two
    processes on one database would therefore end each other's runs.
    """
    descriptor = os.open(data_dir / LOCK_FILE, os.O_RDWR | os.O_CREAT, _PRIVATE_FILE)
    handle = os.fdopen(descriptor, "r+")
    try:
        try:
            _lock(handle)
        except OSError:
            raise TransportError(
                f"another kasal run is using {data_dir}; wait for it, or use a different data_dir"
            ) from None
        yield
    finally:
        handle.close()  # closing the file releases the lock


@contextmanager
def _environment(values: Mapping[str, str]) -> Iterator[None]:
    """Set variables for the duration of the block and put the old state back."""
    before = {name: os.environ.get(name) for name in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for name, old in before.items():
            if old is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = old


@contextmanager
def _private_files() -> Iterator[None]:
    """Files created in the block are readable by their owner only.

    The data directory holds the database with the imported crews' tool
    settings and the logs of their runs. The mask is inherited by the run's
    child process, so its log files are covered as well.

    The mask belongs to the whole process, not to this block: a thread that
    creates a file elsewhere while the app is open gets an owner-only file
    too. What ``local_app`` creates itself (the directory, the logs folder,
    the lock file) is given its mode explicitly and does not depend on the
    mask; the mask is what covers the files the backend creates (the
    database, its journal, the log files), which this module never opens.
    """
    before = os.umask(0o077)
    try:
        yield
    finally:
        os.umask(before)


def _prepare_data_directory(data_dir: Path) -> tuple[Path, Path, Path]:
    """Make the data directory ready for a run; return it with its database and logs.

    Blocking file calls: run it in a worker thread, not on the event loop.
    """
    given = Path(data_dir).expanduser().absolute()
    data_dir = _data_directory(given)
    database = data_dir / KASAL_DATABASE
    logs = data_dir / "logs"
    logs.mkdir(exist_ok=True, mode=_PRIVATE_DIR)  # made by this run, in its folder
    if database.is_file():  # left by an earlier version, or copied in
        try:
            database.chmod(_PRIVATE_FILE)
        except OSError:
            pass
    return data_dir, database, logs


def _data_directory(path: Path) -> Path:
    """Create the data directory for its owner only, or accept one that is Kasal's.

    A folder that does not exist is created private. An empty folder, or one that
    already holds Kasal's database or lock file, is made private. Any other folder
    with files in it is someone else's (``data_dir: ~`` is a home folder): its mode
    is not changed and the run is refused, rather than locking the owner out.

    The folder itself must not be a symbolic link. A link is refused rather than
    followed: its target is then not judged, nor chmod-ed, on the link's say-so.
    The same rule applies to output folders (``artifacts``, ``kasal init``). A
    link above the folder (``/tmp`` on macOS) is normal and is not refused.

    Returns:
        The folder's real path, with the links above it resolved.
    """
    if path.is_symlink():
        raise TransportError(
            f"{path} is a symbolic link; choose a real folder for server.data_dir "
            "(a link is refused, not followed, so the folder it points at keeps its "
            "permissions and its contents)"
        )
    if path.exists() and not path.is_dir():
        raise TransportError(f"{path} is not a folder; choose a folder for data_dir")
    try:
        if path.is_dir() and any(path.iterdir()) and not _is_kasal_folder(path):
            raise TransportError(
                f"{path} holds files that are not Kasal's (it has no {LOCK_FILE} or "
                f"{KASAL_DATABASE}), so its permissions are left as they are. Choose "
                "an empty folder for server.data_dir, or the folder of an earlier run"
            )
        path.mkdir(parents=True, exist_ok=True, mode=_PRIVATE_DIR)
        path.chmod(_PRIVATE_DIR)
    except OSError as error:
        raise TransportError(
            f"{path} cannot be made private for this run ({type(error).__name__})"
        ) from None
    return path.resolve()


def _is_kasal_folder(path: Path) -> bool:
    return any((path / marker).exists() for marker in (LOCK_FILE, KASAL_DATABASE))


def _refuse_run_child() -> None:
    """Stop when this is the child process of a run, started without a main guard."""
    if multiprocessing.parent_process() is None:
        return
    raise TransportError(
        "kasal.sdk was started inside the child process of a run. A run executes in a "
        "child process that imports your script again; put the code that starts Kasal "
        'under  if __name__ == "__main__":  so the child does not start a second app'
    )


def _forget_identity_fallback(app: Any) -> None:
    """Make the app decide again, on its next use, who an unsigned request runs as.

    The app builds its middleware on the first request and the development
    identity (``LOCAL_DEV_AUTH``) is read at that moment. The app object stays
    importable after ``local_app`` exits; serving it from the same process
    afterwards would otherwise still run every unsigned request as the
    development user. Dropping the built middleware makes the next use read the
    environment as it is then.
    """
    if getattr(app, "middleware_stack", None) is not None:
        app.middleware_stack = None


def _console_handlers() -> list[logging.Handler]:
    loggers = [logging.getLogger()] + [
        item
        for item in logging.Logger.manager.loggerDict.values()
        if isinstance(item, logging.Logger)
    ]
    return [
        handler
        for logger in loggers
        for handler in logger.handlers
        # A FileHandler is a StreamHandler too: the log files must stay complete.
        if isinstance(handler, logging.StreamHandler)
        and not isinstance(handler, logging.FileHandler)
    ]


class _Quiet:
    """Keeps the backend's console logging to errors; the log files are untouched."""

    def __init__(self, active: bool) -> None:
        self._active = active
        self._levels: dict[logging.Handler, int] = {}

    def apply(self) -> None:
        """Lower every console handler that exists now (call again after startup)."""
        if not self._active:
            return
        for handler in _console_handlers():
            if handler not in self._levels:
                self._levels[handler] = handler.level
                handler.setLevel(max(handler.level, logging.ERROR))

    def restore(self) -> None:
        for handler, level in self._levels.items():
            handler.setLevel(level)
        self._levels.clear()


def _load_app(backend: Path, database: Path) -> Any:
    """Import the FastAPI app for ``database``; refuse a second database in one process."""
    global _loaded_database
    if "src.main" in sys.modules:
        if _loaded_database is None:
            raise TransportError(
                "the Kasal backend is already loaded in this process and was not started by "
                "kasal.sdk; run headless from a separate process"
            )
        if _loaded_database != database:
            raise TransportError(
                f"this process already runs Kasal on {_loaded_database.parent}; "
                "one process serves one data_dir"
            )
    # Imported by name: the backend is on the path only once local_app put it there.
    app = importlib.import_module("src.main").app

    if not str(Path(sys.modules["src.main"].__file__ or "").resolve()).startswith(
        str(backend)
    ):
        raise TransportError(
            "a different package named 'src' is on the path before Kasal's backend"
        )
    _loaded_database = database
    return app


@asynccontextmanager
async def local_app(
    data_dir: Path,
    *,
    extra_env: Mapping[str, str] | None = None,
    quiet: bool = True,
) -> AsyncIterator[httpx.AsyncClient]:
    """Run Kasal inside this process and yield a client connected to it.

    Nothing listens on a port and no UI is served. The database (SQLite) and
    the logs live in ``data_dir``, which this process holds exclusively.

    Four variables are set regardless of the caller's environment, because the
    isolation depends on them:

    - ``DATABASE_TYPE=sqlite`` and ``SQLITE_DB_PATH``: startup cancels the runs
      its database lists as running, so the app must never open a database
      that a server is using.
    - ``LOG_DIR``: the run's logs belong next to its database, where a failed
      run is diagnosed.
    - ``LOCAL_DEV_AUTH=true``: requests run as the local development user;
      there is no proxy in front to say who is calling. It applies to this
      app while the block is open and is withdrawn from the app on exit.

    Every other variable keeps the value the caller set. ``extra_env`` adds
    variables for the lifetime of the app (for example ``databricks_env``); it
    may not name one of the four. The environment, ``sys.path`` and console
    logging are put back on exit, also when the block raises. Processes
    started while the block is open inherit the environment as it is then.

    ``data_dir`` and what is created in it are readable by their owner only:
    the database keeps the tool settings of the imported crews.

    Args:
        data_dir: Created when missing.
        extra_env: Variables to set while the app runs.
        quiet: Limit the backend's console logging to errors. The files under
            ``<data_dir>/logs`` are complete either way.

    Raises:
        TransportError: the directory is in use by another run, the backend is
            not installed, this process already runs Kasal on another
            directory, or this is the child process of a run (no main guard).
    """
    _refuse_run_child()
    extra = dict(extra_env or {})
    reserved = sorted(set(extra) & set(OWNED_ENV))
    if reserved:
        raise TransportError(f"extra_env may not set {', '.join(reserved)}")
    # Filesystem work (stat, mkdir, chmod) stays off the event loop.
    data_dir, database, logs = await asyncio.to_thread(
        _prepare_data_directory, data_dir
    )
    backend = app_dir()
    owned = {
        "DATABASE_TYPE": "sqlite",
        "SQLITE_DB_PATH": str(database),
        "LOG_DIR": str(logs),
        "LOCAL_DEV_AUTH": "true",
    }
    quieter = _Quiet(quiet)
    added_path = str(backend) not in sys.path
    app: Any = None
    with _exclusive(data_dir), _environment({**extra, **owned}), _private_files():
        if added_path:
            sys.path.insert(0, str(backend))
        try:
            # Importing the backend creates its console handlers and logs a few
            # hundred lines through them before there is a handler to lower.
            previous_disable = logging.root.manager.disable
            if quiet:
                logging.disable(logging.WARNING)
            try:
                app = _load_app(backend, database)
            finally:
                logging.disable(previous_disable)
            quieter.apply()
            async with app.router.lifespan_context(app):
                # The catalogue (tools, models) is seeded by a background task;
                # a request that arrives before it finishes finds no tools.
                seeding = getattr(app.state, "seeder_task", None)
                if seeding is not None:
                    await seeding
                quieter.apply()
                async with httpx.AsyncClient(
                    # An error inside the app becomes a 500 answer, as it would
                    # over the network. Raised here instead, its text (which can
                    # quote a request) would reach the caller's console.
                    transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                    base_url=LOCAL_BASE_URL,
                    timeout=_REQUEST_TIMEOUT,
                ) as client:
                    yield client
        finally:
            if app is not None:
                _forget_identity_fallback(app)
            quieter.restore()
            if added_path and str(backend) in sys.path:
                sys.path.remove(str(backend))
