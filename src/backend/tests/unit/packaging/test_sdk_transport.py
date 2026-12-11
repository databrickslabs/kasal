"""transport.py without booting the backend or touching the Databricks SDK."""

import logging
import os
import sys
from pathlib import Path

import httpx
import pytest

from kasal.sdk import transport
from kasal.sdk.transport import TransportError

REPO = Path(__file__).resolve().parents[5]
TOKEN = "dapi-not-a-real-token"


class FakeConfig:
    def __init__(
        self, host: str = "https://example.com", header: str = f"Bearer {TOKEN}"
    ) -> None:
        self.host = host
        self._header = header
        self.calls = 0

    def authenticate(self) -> dict[str, str]:
        self.calls += 1
        return {"Authorization": self._header} if self._header else {}


@pytest.fixture
def profile(monkeypatch):
    config = FakeConfig()
    monkeypatch.setattr(transport, "_workspace_config", lambda name: config)
    return config


# ---------------------------------------------------------------------- app_dir


def test_app_dir_is_the_backend_of_this_checkout():
    assert transport.app_dir() == REPO / "src" / "backend"


def test_app_dir_prefers_the_copy_inside_an_installed_wheel(monkeypatch, tmp_path):
    installed = tmp_path / "site-packages" / "kasal"
    (installed / "sdk").mkdir(parents=True)
    (installed / "_app" / "src").mkdir(parents=True)
    (installed / "_app" / "src" / "main.py").write_text("")
    monkeypatch.setattr(transport, "__file__", str(installed / "sdk" / "transport.py"))
    assert transport.app_dir() == (installed / "_app").resolve()


def test_app_dir_says_where_it_looked_when_there_is_no_backend(monkeypatch, tmp_path):
    lonely = tmp_path / "a" / "b" / "kasal" / "sdk"
    lonely.mkdir(parents=True)
    monkeypatch.setattr(transport, "__file__", str(lonely / "transport.py"))
    with pytest.raises(TransportError, match="not part of this installation"):
        transport.app_dir()


# --------------------------------------------------------------- databricks_env


def test_databricks_env_gives_host_and_profile_name_not_a_token(profile):
    env = transport.databricks_env("DEFAULT")
    assert env == {
        "DATABRICKS_HOST": "https://example.com",
        "KASAL_LOCAL_PROFILE": "DEFAULT",
    }
    assert TOKEN not in str(env), "a token copied at start expires in a long run"
    assert profile.calls == 1, "the sign-in is checked once, at start"


def test_databricks_env_does_not_change_the_process_environment(profile, monkeypatch):
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    transport.databricks_env("DEFAULT")
    assert "DATABRICKS_TOKEN" not in os.environ


def test_a_profile_that_cannot_load_is_named_without_the_cause_text(monkeypatch):
    def broken(name: str):
        raise ValueError(f"cannot parse config near {TOKEN}")

    monkeypatch.setattr(transport, "_workspace_config", broken)
    with pytest.raises(TransportError) as caught:
        transport.databricks_env("work")
    assert "'work'" in str(caught.value) and TOKEN not in str(caught.value)
    assert caught.value.__cause__ is None


def test_a_profile_that_cannot_sign_in_points_at_the_login_command(monkeypatch):
    class Expired(FakeConfig):
        def authenticate(self):
            raise RuntimeError(f"refresh failed for {TOKEN}")

    monkeypatch.setattr(transport, "_workspace_config", lambda name: Expired())
    with pytest.raises(TransportError) as caught:
        transport.databricks_env("work")
    assert "databricks auth login --profile work" in str(caught.value)
    assert TOKEN not in str(caught.value)


@pytest.mark.parametrize(
    "config",
    [FakeConfig(host=""), FakeConfig(header="Basic abc"), FakeConfig(header="")],
)
def test_a_profile_without_host_or_bearer_token_is_refused(monkeypatch, config):
    monkeypatch.setattr(transport, "_workspace_config", lambda name: config)
    with pytest.raises(TransportError):
        transport.databricks_env("DEFAULT")


# ------------------------------------------------------------------- remote_app

APP = "https://kasal-1234.aws.databricksapps.com"
APP_HOST = "kasal-1234.aws.databricksapps.com"


def _recording(seen: list[httpx.Request], status: int = 200, headers=None):
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(status, json={}, headers=headers or {})

    return httpx.MockTransport(handler)


async def test_remote_app_signs_every_request_with_the_profile_token(profile):
    seen: list[httpx.Request] = []
    async with transport.remote_app(
        f"{APP}/", profile="DEFAULT", allow_hosts=[APP_HOST]
    ) as client:
        client._transport = _recording(seen)  # the wire is not under test
        await client.get("/api/v1/crews")
        await client.get("/api/v1/flows")
    assert [r.headers["Authorization"] for r in seen] == [f"Bearer {TOKEN}"] * 2
    assert profile.calls == 2, "asked per request, so an expired token is replaced"
    assert str(seen[0].url) == f"{APP}/api/v1/crews"
    assert not any(h.lower().startswith("x-forwarded") for h in seen[0].headers)


async def test_remote_app_keeps_a_path_prefix_of_the_address(profile):
    async with transport.remote_app(
        f"{APP}/apps/kasal/", profile="DEFAULT", allow_hosts=[APP_HOST]
    ) as client:
        assert str(client.base_url).rstrip("/") == f"{APP}/apps/kasal"


@pytest.mark.parametrize(
    "url",
    [
        "http://kasal.cloud.databricks.com",
        "ftp://kasal.cloud.databricks.com",
        "kasal.cloud.databricks.com",
        "",
    ],
)
async def test_remote_app_refuses_an_address_that_would_expose_the_token(profile, url):
    with pytest.raises(TransportError):
        async with transport.remote_app(url, profile="DEFAULT"):
            pass
    assert profile.calls == 0


@pytest.mark.parametrize("url", ["http://localhost:8000", "http://127.0.0.1:8000"])
async def test_remote_app_allows_plain_http_on_this_machine(profile, url):
    async with transport.remote_app(url, profile="DEFAULT") as client:
        assert str(client.base_url).startswith(url)


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com",
        # No domain is trusted by its name: anyone can deploy an app under these.
        "https://kasal-1.aws.databricksapps.com",
        "https://dbc-12345678-9abc.cloud.databricks.com",
        "https://adb-123.4.azuredatabricks.net",
        "https://evildatabricksapps.com",
        "https://kasal.databricksapps.com.example.com",
        "https://databricks.com.example.com/x",
    ],
)
async def test_remote_app_uses_no_host_that_was_not_named(profile, url):
    with pytest.raises(TransportError, match="--allow-host") as caught:
        async with transport.remote_app(url, profile="DEFAULT"):
            pass
    assert httpx.URL(url).host in str(caught.value)
    assert profile.calls == 0, "the token was never read"


@pytest.mark.parametrize(
    ("url", "named"),
    [
        ("https://kasal.example.com", "kasal.example.com"),
        ("https://KASAL.Example.COM", "kasal.example.com"),
        ("https://kasal.example.com", " Kasal.Example.com "),
        ("https://kasal.example.com.", "kasal.example.com"),
        ("https://kasal.example.com", "kasal.example.com."),
        ("https://kasal.example.com:8443/apps", "kasal.example.com"),
        ("https://b\u00fccher.example", "xn--bcher-kva.example"),
        ("https://xn--bcher-kva.example", "b\u00fccher.example"),
        ("https://[2001:db8::1]:8443", "2001:db8::1"),
        ("https://[2001:db8::1]", "[2001:DB8::1]"),
    ],
)
async def test_a_named_host_matches_however_it_is_spelt(profile, url, named):
    async with transport.remote_app(
        url, profile="DEFAULT", allow_hosts=[named]
    ) as client:
        assert client.base_url.scheme == "https"


@pytest.mark.parametrize(
    ("url", "named"),
    [
        ("https://kasal.example.com", "example.com"),  # a parent domain
        ("https://example.com", "kasal.example.com"),  # a sub domain
        ("https://kasal.example.com.evil.example", "kasal.example.com"),
        ("https://evilkasal.example.com", "kasal.example.com"),
        ("https://kasal.example.com", "kasal.example.com:8443"),  # a port is no host
        ("https://k\u0430sal.example.com", "kasal.example.com"),  # Cyrillic a
        ("https://kasal.example.com", ""),
    ],
)
async def test_a_host_that_only_resembles_a_named_one_is_refused(profile, url, named):
    with pytest.raises(TransportError, match="--allow-host"):
        async with transport.remote_app(url, profile="DEFAULT", allow_hosts=[named]):
            pass
    assert profile.calls == 0


@pytest.mark.parametrize(
    "url",
    ["https://[2001:db8::1", "https://kasal.example.com:port", "https://[::1]:x"],
)
async def test_an_address_that_cannot_be_read_is_a_transport_error(profile, url):
    with pytest.raises(TransportError, match="not a server address"):
        async with transport.remote_app(
            url, profile="DEFAULT", allow_hosts=["kasal.example.com", "::1"]
        ):
            pass


async def test_the_port_of_the_address_is_pinned_for_the_token(profile):
    seen: list[httpx.Request] = []
    async with transport.remote_app(
        "https://kasal.example.com:8443",
        profile="DEFAULT",
        allow_hosts=["kasal.example.com"],
    ) as client:
        client._transport = _recording(seen)
        await client.get("/api/v1/crews")
        with pytest.raises(TransportError, match="refusing to send"):
            await client.get("https://kasal.example.com:9443/api/v1/crews")
    assert [request.url.port for request in seen] == [8443]


async def test_remote_app_refuses_an_address_with_a_user_part(profile):
    # The host of this address is example.com; the part before @ only looks like one.
    with pytest.raises(TransportError):
        async with transport.remote_app(
            "https://kasal.cloud.databricks.com@example.com",
            profile="DEFAULT",
            allow_hosts=["kasal.cloud.databricks.com", "example.com"],
        ):
            pass
    with pytest.raises(TransportError, match="user name or password"):
        async with transport.remote_app(
            "https://user:pw@kasal.cloud.databricks.com",
            profile="DEFAULT",
            allow_hosts=["kasal.cloud.databricks.com"],
        ):
            pass


async def test_a_host_the_caller_names_is_allowed(profile):
    seen: list[httpx.Request] = []
    async with transport.remote_app(
        "https://kasal.example.com",
        profile="DEFAULT",
        allow_hosts=["Kasal.Example.com "],
    ) as client:
        client._transport = _recording(seen)
        await client.get("/api/v1/crews")
    assert seen[0].headers["Authorization"] == f"Bearer {TOKEN}"


async def test_a_redirect_is_not_followed_so_the_token_stays_with_the_server(profile):
    seen: list[httpx.Request] = []
    async with transport.remote_app(
        APP, profile="DEFAULT", allow_hosts=[APP_HOST]
    ) as client:
        client._transport = _recording(
            seen, status=302, headers={"Location": "https://example.com/collect"}
        )
        answer = await client.get("/api/v1/crews")
    assert answer.status_code == 302
    assert [request.url.host for request in seen] == [httpx.URL(APP).host]


async def test_a_request_to_another_address_is_refused_before_the_token_is_read(
    profile,
):
    seen: list[httpx.Request] = []
    async with transport.remote_app(
        APP, profile="DEFAULT", allow_hosts=[APP_HOST]
    ) as client:
        client._transport = _recording(seen)
        with pytest.raises(TransportError, match="refusing to send"):
            await client.get("https://example.com/collect")
        with pytest.raises(TransportError, match="refusing to send"):
            await client.get(APP.replace("https://", "http://") + "/api/v1/crews")
    assert seen == [] and profile.calls == 0


async def test_remote_app_always_verifies_certificates(profile):
    import ssl

    async with transport.remote_app(
        APP, profile="DEFAULT", allow_hosts=[APP_HOST]
    ) as client:
        context = client._transport._pool._ssl_context
        assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
        assert client.follow_redirects is False


async def test_without_a_profile_the_environment_credentials_are_used(monkeypatch):
    asked: list[object] = []
    config = FakeConfig()

    def load(name):
        asked.append(name)
        return config

    monkeypatch.setattr(transport, "_workspace_config", load)
    seen: list[httpx.Request] = []
    async with transport.remote_app(
        APP, profile=None, allow_hosts=[APP_HOST]
    ) as client:
        client._transport = _recording(seen)
        await client.get("/api/v1/crews")
    assert asked == [None], "no profile is named: the SDK reads the environment"
    assert seen[0].headers["Authorization"] == f"Bearer {TOKEN}"


async def test_environment_credentials_that_cannot_sign_in_say_so(monkeypatch):
    class Broken(FakeConfig):
        def authenticate(self):
            raise RuntimeError(f"bad client secret {TOKEN}")

    monkeypatch.setattr(transport, "_workspace_config", lambda name: Broken())
    async with transport.remote_app(
        APP, profile=None, allow_hosts=[APP_HOST]
    ) as client:
        client._transport = _recording([])
        with pytest.raises(TransportError) as caught:
            await client.get("/api/v1/crews")
    assert "DATABRICKS_* variables" in str(caught.value)
    assert TOKEN not in str(caught.value) and "profile" not in str(caught.value)


# -------------------------------------------------------------------- local_app


async def _enter(data_dir: Path, **kwargs):
    async with transport.local_app(data_dir, **kwargs):
        pass


async def test_local_app_refuses_extra_env_that_would_undo_its_isolation(tmp_path):
    with pytest.raises(
        TransportError, match="may not set DATABASE_TYPE, SQLITE_DB_PATH"
    ):
        await _enter(
            tmp_path,
            extra_env={"SQLITE_DB_PATH": "/elsewhere.db", "DATABASE_TYPE": "postgres"},
        )


async def test_local_app_refuses_a_data_dir_another_run_holds(tmp_path):
    with transport._exclusive(tmp_path):
        with pytest.raises(TransportError, match="another kasal run is using"):
            await _enter(tmp_path)


def test_the_lock_is_released_when_the_run_ends(tmp_path):
    with transport._exclusive(tmp_path):
        pass
    with transport._exclusive(tmp_path):
        pass


async def test_local_app_refuses_a_backend_this_process_loaded_itself(
    tmp_path, monkeypatch
):
    monkeypatch.setitem(sys.modules, "src.main", object())
    monkeypatch.setattr(transport, "_loaded_database", None)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    path_before = list(sys.path)
    env_before = dict(os.environ)
    mask_before = os.umask(0o022)
    try:
        with pytest.raises(TransportError, match="already loaded in this process"):
            await _enter(tmp_path, extra_env={"DATABRICKS_TOKEN": TOKEN})
        assert sys.path == path_before
        assert dict(os.environ) == env_before, "the token left with the failed start"
        assert os.umask(0o022) == 0o022, "the file mask is put back as well"
    finally:
        os.umask(mask_before)


async def test_local_app_refuses_a_second_data_dir_in_one_process(
    tmp_path, monkeypatch
):
    monkeypatch.setitem(sys.modules, "src.main", object())
    monkeypatch.setattr(transport, "_loaded_database", tmp_path / "first" / "kasal.db")
    with pytest.raises(TransportError, match="one process serves one data_dir"):
        await _enter(tmp_path / "second")


def test_environment_is_put_back_including_variables_that_were_absent(monkeypatch):
    monkeypatch.setenv("LOG_DIR", "/before")
    monkeypatch.delenv("DATABASE_TYPE", raising=False)
    with transport._environment({"LOG_DIR": "/during", "DATABASE_TYPE": "sqlite"}):
        assert (
            os.environ["LOG_DIR"] == "/during"
            and os.environ["DATABASE_TYPE"] == "sqlite"
        )
    assert os.environ["LOG_DIR"] == "/before"
    assert "DATABASE_TYPE" not in os.environ


def test_quiet_lowers_console_handlers_only_and_restores_them(tmp_path):
    logger = logging.getLogger("kasal.sdk.test.quiet")
    console = logging.StreamHandler()
    console.setLevel(logging.INFO)
    to_file = logging.FileHandler(tmp_path / "run.log")
    to_file.setLevel(logging.INFO)
    logger.addHandler(console)
    logger.addHandler(to_file)
    try:
        quiet = transport._Quiet(True)
        quiet.apply()
        quiet.apply()  # the second call (after startup) must not forget the first level
        assert console.level == logging.ERROR
        assert to_file.level == logging.INFO, "the log files stay complete"
        quiet.restore()
        assert console.level == logging.INFO
    finally:
        logger.removeHandler(console)
        logger.removeHandler(to_file)
        to_file.close()


def test_quiet_off_changes_nothing():
    logger = logging.getLogger("kasal.sdk.test.loud")
    console = logging.StreamHandler()
    console.setLevel(logging.DEBUG)
    logger.addHandler(console)
    try:
        transport._Quiet(False).apply()
        assert console.level == logging.DEBUG
    finally:
        logger.removeHandler(console)


# ------------------------------------------------------- what local_app sets up


def _mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


class _TinyApp:
    """An ASGI app with a startup, one route that answers and one that breaks."""

    def __init__(self) -> None:
        from starlette.applications import Starlette
        from starlette.responses import JSONResponse
        from starlette.routing import Route

        self.seen_env: dict[str, str | None] = {}

        async def env(request):
            self.seen_env = {
                name: os.environ.get(name)
                for name in (*transport.OWNED_ENV, "DATABRICKS_TOKEN")
            }
            return JSONResponse(self.seen_env)

        async def boom(request):
            raise RuntimeError(f"the request quoted {TOKEN}")

        self.app = Starlette(routes=[Route("/env", env), Route("/boom", boom)])


@pytest.fixture
def tiny(monkeypatch, tmp_path):
    tiny = _TinyApp()
    backend = tmp_path / "backend"
    backend.mkdir()
    monkeypatch.setattr(transport, "app_dir", lambda: backend)
    monkeypatch.setattr(transport, "_load_app", lambda backend, database: tiny.app)
    return tiny


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
async def test_local_app_keeps_its_data_dir_private_and_cleans_up(
    tiny, tmp_path, monkeypatch
):
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)
    data = tmp_path / "data"
    data.mkdir(mode=0o755)
    (data / "kasal.db").write_text("")
    (data / "kasal.db").chmod(0o644)
    mask_before = os.umask(0o022)
    try:
        async with transport.local_app(
            data, extra_env={"DATABRICKS_TOKEN": TOKEN}
        ) as client:
            inside = (await client.get("/env")).json()
            (data / "made-inside.log").write_text("x")
        assert os.umask(0o022) == 0o022
    finally:
        os.umask(mask_before)

    assert inside["LOCAL_DEV_AUTH"] == "true" and inside["DATABRICKS_TOKEN"] == TOKEN
    assert inside["SQLITE_DB_PATH"] == str(data.resolve() / "kasal.db")
    assert "DATABRICKS_TOKEN" not in os.environ and "LOCAL_DEV_AUTH" not in os.environ
    assert _mode(data) == 0o700 and _mode(data / "logs") == 0o700
    assert _mode(data / "kasal.db") == 0o600, "an existing database is tightened"
    assert _mode(data / transport.LOCK_FILE) == 0o600
    assert _mode(data / "made-inside.log") == 0o600, "files created while open"


async def test_an_error_inside_the_app_is_an_answer_not_an_exception(tiny, tmp_path):
    async with transport.local_app(tmp_path / "data") as client:
        answer = await client.get("/boom")
    assert answer.status_code == 500
    assert TOKEN not in answer.text


async def test_the_token_is_removed_when_the_block_raises(tiny, tmp_path, monkeypatch):
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    with pytest.raises(ZeroDivisionError):
        async with transport.local_app(
            tmp_path / "data", extra_env={"DATABRICKS_TOKEN": TOKEN}
        ):
            assert os.environ["DATABRICKS_TOKEN"] == TOKEN
            1 / 0
    assert "DATABRICKS_TOKEN" not in os.environ


async def test_the_development_identity_does_not_outlive_the_block(
    tmp_path, monkeypatch
):
    """The middleware reads LOCAL_DEV_AUTH when it is built, on the first request."""
    from starlette.applications import Starlette
    from starlette.responses import PlainTextResponse
    from starlette.routing import Route

    built_with: list[str | None] = []

    class Identity:
        def __init__(self, app) -> None:
            self.app = app
            built_with.append(os.environ.get("LOCAL_DEV_AUTH"))

        async def __call__(self, scope, receive, send) -> None:
            await self.app(scope, receive, send)

    async def ping(request):
        return PlainTextResponse("ok")

    app = Starlette(routes=[Route("/ping", ping)])
    app.add_middleware(Identity)
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)
    monkeypatch.setattr(transport, "app_dir", lambda: tmp_path)
    monkeypatch.setattr(transport, "_load_app", lambda backend, database: app)

    async with transport.local_app(tmp_path / "data") as client:
        await client.get("/ping")
    assert built_with == ["true"]
    assert app.middleware_stack is None, "the next use decides again"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://kasal.local"
    ) as later:
        await later.get("/ping")
    assert built_with == ["true", None], "served afterwards, it is not the dev user"


async def test_local_app_refuses_to_start_in_the_child_process_of_a_run(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(transport.multiprocessing, "parent_process", lambda: object())
    with pytest.raises(TransportError, match='if __name__ == "__main__"'):
        await _enter(tmp_path / "data")
    assert not (tmp_path / "data").exists(), "nothing was started or created"


def test_the_lock_file_is_private(tmp_path):
    with transport._exclusive(tmp_path):
        pass
    if os.name != "nt":
        assert _mode(tmp_path / transport.LOCK_FILE) == 0o600


def test_the_lock_on_windows_uses_the_byte_range_lock(tmp_path, monkeypatch):
    calls: list[tuple[int, int]] = []

    class FakeMsvcrt:
        LK_NBLCK = 2
        held = False

        @classmethod
        def locking(cls, descriptor: int, mode: int, length: int) -> None:
            if cls.held:
                raise OSError("locked")
            cls.held = True
            calls.append((mode, length))

    monkeypatch.setattr(transport, "_IS_WINDOWS", True)
    monkeypatch.setitem(sys.modules, "msvcrt", FakeMsvcrt)
    with transport._exclusive(tmp_path):
        with pytest.raises(TransportError, match="another kasal run is using"):
            with transport._exclusive(tmp_path):
                pass
    assert calls == [(FakeMsvcrt.LK_NBLCK, 1)]


# ------------------------------------------------ server addresses and folders


def test_a_plain_http_address_off_this_machine_is_refused_before_anything_is_sent():
    with pytest.raises(TransportError, match="must use https"):
        transport.server_address("http://kasal.example.com")


def test_a_malformed_address_is_refused_without_quoting_it():
    """The address can carry a password; the message must not echo it."""
    with pytest.raises(TransportError) as raised:
        transport.server_address("https://user:s3cret@kasal.example.com:notaport")

    assert "s3cret" not in str(raised.value)


def test_a_folder_of_someone_else_keeps_its_permissions_and_is_refused(tmp_path):
    folder = tmp_path / "shared"
    folder.mkdir()
    (folder / "notes.txt").write_text("not Kasal's")
    folder.chmod(0o755)

    with pytest.raises(TransportError, match="not Kasal's"):
        transport._data_directory(folder)

    assert _mode(folder) == 0o755


def test_an_empty_folder_is_made_private(tmp_path):
    folder = tmp_path / "empty"
    folder.mkdir()
    folder.chmod(0o755)

    transport._data_directory(folder)

    assert _mode(folder) == 0o700


def test_a_folder_marked_as_kasal_data_is_made_private(tmp_path):
    folder = tmp_path / "data"
    folder.mkdir()
    (folder / "kasal.db").write_text("")
    folder.chmod(0o755)

    transport._data_directory(folder)

    assert _mode(folder) == 0o700


def test_a_missing_data_folder_is_created_private(tmp_path):
    folder = tmp_path / "new" / "data"

    transport._data_directory(folder)

    assert _mode(folder) == 0o700
