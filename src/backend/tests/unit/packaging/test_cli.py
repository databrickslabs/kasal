"""The `kasal` command: the server as before, and the headless commands.

Nothing boots here: the server test replaces uvicorn and the app, and the
headless tests replace the runner's `run`.
"""

import asyncio
import json
import os
import sys
import types
from pathlib import Path
from typing import Any, Iterator

import pytest

from kasal import cli
from kasal.sdk import runner
from kasal.sdk.runner import RunOutcome
from kasal.sdk.validation import Problem

SECRET = "s3cr3t-value-never-shown"


def crew() -> dict[str, Any]:
    return {
        "id": "crew-1",
        "name": "Config crew",
        "nodes": [
            {
                "id": "agent-a",
                "type": "agentNode",
                "data": {"role": "r", "tools": ["90"]},
            },
            {
                "id": "task-t",
                "type": "taskNode",
                "data": {"label": "Task", "description": "Do it.", "tools": ["90"]},
            },
        ],
        "edges": [],
    }


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "crew.json").write_text(json.dumps(crew()), encoding="utf-8")
    settings = tmp_path / "kasal.yml"
    settings.write_text(
        "version: 1\n"
        # Not a profile sign-in: that one earns every run of the default length
        # a reminder about its token, which is not what these tests are about.
        "databricks:\n  auth: env\n"
        "variables:\n  catalog: main\n"
        "runs:\n"
        "  config:\n"
        "    definition: crew.json\n"
        "    tool_configs:\n"
        "      Pipeline Config Generator:\n"
        "        catalog: ${var:catalog}\n"
        "  broken:\n"
        "    definition: crew.json\n"
        "    tool_configs:\n"
        "      Pipeline Config Generator:\n"
        "        catalog: ${var:not_set}\n",
        encoding="utf-8",
    )
    return settings


def code_of(argv: list[str]) -> int:
    """The exit code `main` ends with (0 when it simply returns)."""
    try:
        cli.main(argv)
    except SystemExit as exit_:
        return int(exit_.code or 0)
    return 0


# ----------------------------------------------------------------- serve


SERVE_ENV = ("DATABASE_TYPE", "SQLITE_DB_PATH", "LOG_DIR")
SERVE_MODULES = ("uvicorn", "src", "src.main", "fastapi", "fastapi.staticfiles")


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[dict[str, Any]]:
    """Stand-ins for uvicorn and the app, so `serve` runs without booting.

    `serve` writes the process environment and imports `src.main`. Both are put
    back by hand: `monkeypatch.delenv` on a variable that is not set records
    nothing to undo, so what `serve` then sets would stay for every later test
    of this worker (which is the backend's own suite).
    """
    seen: dict[str, Any] = {}

    def run(app: Any, **options: Any) -> None:
        seen["app"], seen["options"] = app, options

    environment = {name: os.environ.get(name) for name in SERVE_ENV}
    modules = {name: sys.modules.get(name) for name in SERVE_MODULES}
    path = list(sys.path)
    for name in SERVE_ENV:
        os.environ.pop(name, None)
    app = types.SimpleNamespace(mount=lambda *a, **k: seen.setdefault("mounted", a))
    sys.modules["uvicorn"] = types.SimpleNamespace(run=run)  # type: ignore[assignment]
    sys.modules["src"] = types.ModuleType("src")
    sys.modules["src.main"] = types.SimpleNamespace(app=app)  # type: ignore[assignment]
    monkeypatch.setattr(cli, "_APP_DIR", tmp_path / "_app")
    seen["app_object"] = app
    try:
        yield seen
    finally:
        sys.path[:] = path
        for name, module in modules.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
        for name, value in environment.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def test_serving_leaves_no_trace_in_the_process(tmp_path: Path) -> None:
    """The fixture above, checked: after a served test the environment and the
    imported modules are what they were."""
    before = (
        {name: os.environ.get(name) for name in SERVE_ENV},
        {name: sys.modules.get(name) for name in SERVE_MODULES},
        list(sys.path),
    )
    fixture = served.__wrapped__  # type: ignore[attr-defined]
    monkeypatch = pytest.MonkeyPatch()
    steps = fixture(monkeypatch, tmp_path)
    next(steps)
    assert code_of(["--data-dir", str(tmp_path / "d")]) == 0
    assert os.environ["DATABASE_TYPE"] == "sqlite"
    with pytest.raises(StopIteration):
        next(steps)
    monkeypatch.undo()

    assert before == (
        {name: os.environ.get(name) for name in SERVE_ENV},
        {name: sys.modules.get(name) for name in SERVE_MODULES},
        list(sys.path),
    )


def test_bare_kasal_serves_with_the_defaults_it_always_had(
    served: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))

    assert code_of([]) == 0

    assert served["app"] is served["app_object"]
    assert served["options"] == {"host": "127.0.0.1", "port": 8000, "log_level": "info"}
    assert os.environ["DATABASE_TYPE"] == "sqlite"
    assert os.environ["SQLITE_DB_PATH"] == str(tmp_path / ".kasal" / "kasal.db")
    assert os.environ["LOG_DIR"] == str(tmp_path / ".kasal" / "logs")
    assert (tmp_path / ".kasal" / "logs").is_dir()


@pytest.mark.parametrize("prefix", [[], ["serve"]])
def test_the_server_flags_work_with_and_without_the_command(
    served: dict[str, Any], tmp_path: Path, prefix: list[str]
) -> None:
    data = tmp_path / "data"

    code = code_of(
        [*prefix, "--host", "0.0.0.0", "--port", "9000", "--data-dir", str(data)]
    )

    assert code == 0
    assert served["options"]["host"] == "0.0.0.0"
    assert served["options"]["port"] == 9000
    assert (data / "logs").is_dir()
    assert sys.path[0] == str(tmp_path / "_app")


def test_serve_keeps_an_environment_that_is_already_set(
    served: dict[str, Any], tmp_path: Path
) -> None:
    os.environ["DATABASE_TYPE"] = "postgres"  # put back by the fixture

    code_of(["--data-dir", str(tmp_path / "d")])

    assert os.environ["DATABASE_TYPE"] == "postgres"


def test_serve_mounts_the_ui_when_it_is_built(
    served: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    static = tmp_path / "_app" / "frontend_static"
    static.mkdir(parents=True)
    (static / "index.html").write_text("<html></html>")
    staticfiles = types.SimpleNamespace(StaticFiles=lambda **k: ("static", k))
    sys.modules["fastapi"] = types.ModuleType("fastapi")  # put back by the fixture
    sys.modules["fastapi.staticfiles"] = staticfiles  # type: ignore[assignment]

    code_of(["--data-dir", str(tmp_path / "d")])

    assert served["mounted"][0] == "/"


def test_version_prints_and_exits_cleanly(capsys: pytest.CaptureFixture[str]) -> None:
    assert code_of(["--version"]) == 0
    assert capsys.readouterr().out.startswith("kasal ")


def test_help_lists_the_commands(capsys: pytest.CaptureFixture[str]) -> None:
    assert code_of(["--help"]) == 0
    out = capsys.readouterr().out
    assert "--host" in out and "--data-dir" in out
    for command in ("kasal init", "kasal validate", "kasal run"):
        assert command in out


@pytest.mark.parametrize("command", ["init", "validate", "run", "serve"])
def test_every_command_has_help(
    command: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of([command, "--help"]) == 0
    assert f"kasal {command}" in capsys.readouterr().out


def test_a_mistyped_command_does_not_start_a_server(
    served: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["runn", "config"]) == cli.EXIT_CONFIG

    err = capsys.readouterr().err
    assert "unknown command 'runn'" in err and "validate" in err
    assert "app" not in served


def test_options_before_the_command_are_explained(
    served: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["-f", "kasal.yml", "run", "config"]) == cli.EXIT_CONFIG

    assert "kasal run -f FILE RUN" in capsys.readouterr().err
    assert "app" not in served


def test_an_unknown_server_flag_is_still_an_error(served: dict[str, Any]) -> None:
    assert code_of(["--nope"]) == 2
    assert "app" not in served


def test_python_dash_m_kasal_is_guarded() -> None:
    """A run starts a child process that re-imports `__main__`; unguarded, the
    child would start the command again."""
    main_module = Path(cli.__file__).with_name("__main__.py").read_text()
    assert 'if __name__ == "__main__":' in main_module


# -------------------------------------------------------------- validate


def test_validate_passes_a_good_run(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["validate", "-f", str(project), "config"]) == 0
    assert capsys.readouterr().out.startswith("OK: config")


def test_validate_fails_with_exit_2_and_names_the_problem(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["validate", "-f", str(project)]) == cli.EXIT_CONFIG
    err = capsys.readouterr().err
    assert "broken: " in err and "not_set" in err
    assert "1 problem(s)" in err


def test_a_variable_from_the_command_line_fills_the_gap(project: Path) -> None:
    assert code_of(["validate", "-f", str(project), "--var", "not_set=x"]) == 0


@pytest.mark.parametrize(
    ("typed", "value"),
    [
        ("false", False),
        ("true", True),
        ("True", True),
        ("42", 42),
        ("-3", -3),
        ("0", 0),
        ("1.5", 1.5),
        ("main", "main"),
        ("", ""),
        ("a=b", "a=b"),
        ("[1, 2]", "[1, 2]"),
        ("2026-01-01", "2026-01-01"),
        ("{oops", "{oops"),
        # What YAML would have turned into something else:
        ("00123", "00123"),
        ("2024_01", "2024_01"),
        ("1:30", "1:30"),
        ("on", "on"),
        ("yes", "yes"),
        ("null", "null"),
        ("1e3", "1e3"),
        ("0x1F", "0x1F"),
        ('"false"', '"false"'),
        (
            "00000000-0000-0000-0000-000000000001",
            "00000000-0000-0000-0000-000000000001",
        ),
    ],
)
def test_a_command_line_value_is_a_boolean_or_a_plain_number_or_text(
    typed: str, value: Any
) -> None:
    """`--var dry_run=false` as text would be true to the tool that reads it;
    an id or a schema name must reach the tool as it was typed."""
    result = cli._variables([f"name={typed}"])

    assert result == {"name": value}
    assert type(result["name"]) is type(value)


def test_a_malformed_variable_is_a_configuration_error(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["validate", "-f", str(project), "--var", "oops"]) == cli.EXIT_CONFIG
    assert "NAME=VALUE" in capsys.readouterr().err


def test_a_missing_settings_file_is_one_line_not_a_trace(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = code_of(["validate", "-f", str(tmp_path / "nope.yml")])

    err = capsys.readouterr().err
    assert code == cli.EXIT_CONFIG
    assert err.startswith("kasal: ") and err.count("\n") == 1
    assert "Traceback" not in err


def test_verbose_adds_the_trace(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code_of(["validate", "-f", str(tmp_path / "nope.yml"), "--verbose"])

    assert "Traceback" in capsys.readouterr().err


def test_warnings_are_shown_and_do_not_fail(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    text = project.read_text().replace(
        "catalog: ${var:catalog}", f"catalog: main\n        client_secret: {SECRET}"
    )
    project.write_text(text)

    code = code_of(["validate", "-f", str(project), "config"])

    captured = capsys.readouterr()
    assert code == 0
    assert "warning: " in captured.err and "client_secret" in captured.err
    assert SECRET not in captured.err + captured.out


def test_check_secrets_is_passed_on(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: dict[str, Any] = {}

    def validate(settings: Any, names: Any = (), **options: Any) -> list[Problem]:
        seen.update(options, names=list(names))
        return []

    monkeypatch.setattr(runner, "validate", validate)

    assert code_of(["validate", "-f", str(project), "config", "--check-secrets"]) == 0
    assert seen == {
        "check_secrets": True,
        "names": ["config"],
        "trust": False,
        "allow_hosts": (),
    }


def test_a_failure_nobody_foresaw_in_validate_is_a_setup_problem(
    project: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Nothing ran, so exit 1 ("a run did not succeed") would be wrong."""

    def validate(*_args: Any, **_options: Any) -> list[Problem]:
        raise RuntimeError(f"something with {SECRET} in it")

    monkeypatch.setattr(runner, "validate", validate)

    assert code_of(["validate", "-f", str(project)]) == cli.EXIT_CONFIG
    err = capsys.readouterr().err
    assert "unexpected RuntimeError" in err and SECRET not in err


# ------------------------------------------------------------------- run


@pytest.fixture
def ran(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace the runner's `run`; `outcomes` is what it answers with."""
    seen: dict[str, Any] = {"outcomes": None}

    async def run(settings: Any, names: Any, **options: Any) -> list[RunOutcome]:
        seen.update(settings=settings, names=list(names), options=options)
        options["on_event"]("config: RUNNING")
        if seen["outcomes"] is not None:
            return seen["outcomes"]
        return [
            RunOutcome(name, f"exec-{name}", "COMPLETED", None, ()) for name in names
        ]

    monkeypatch.setattr(runner, "run", run)
    return seen


def test_run_reports_each_run_and_exits_0(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["run", "-f", str(project), "config"]) == 0

    captured = capsys.readouterr()
    assert ran["names"] == ["config"]
    assert "COMPLETED" in captured.out and "exec-config" in captured.out
    assert ran["options"]["quiet"] is True
    assert ran["options"]["replace"] is None
    assert ran["options"]["allow_hosts"] == ()


def test_progress_goes_to_stderr_and_the_result_to_stdout(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    """So that the result can be piped, and a CI log shows a long run moving."""
    code_of(["run", "-f", str(project), "config"])

    captured = capsys.readouterr()
    assert "config: RUNNING" in captured.err
    assert "config: RUNNING" not in captured.out


def test_json_prints_the_outcomes_and_nothing_else_on_stdout(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    ran["outcomes"] = [RunOutcome("config", "exec-1", "FAILED", "boom", ())]

    code = code_of(
        ["run", "-f", str(project), "config", "--var", "not_set=x", "broken", "--json"]
    )

    result = json.loads(capsys.readouterr().out)
    assert code == cli.EXIT_RUN_FAILED
    assert result["ok"] is False and result["skipped"] == ["broken"]
    assert result["runs"] == [
        {
            "name": "config",
            "execution_id": "exec-1",
            "status": "FAILED",
            "ok": False,
            "error": "boom",
            "files": [],
        }
    ]


def test_a_run_that_does_not_succeed_exits_1(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    ran["outcomes"] = [RunOutcome("config", "exec-1", "FAILED", "boom", ())]

    code = code_of(
        ["run", "-f", str(project), "config", "--var", "not_set=x", "broken"]
    )

    out = capsys.readouterr().out
    assert code == cli.EXIT_RUN_FAILED
    assert "FAILED" in out
    assert "broken" in out and "SKIPPED" in out
    assert "Output:" not in out


def test_run_refuses_a_file_with_problems_and_starts_nothing(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["run", "-f", str(project), "broken"]) == cli.EXIT_CONFIG
    assert "names" not in ran
    assert "nothing was started" in capsys.readouterr().err


def test_run_needs_a_run_name(project: Path, ran: dict[str, Any]) -> None:
    assert code_of(["run", "-f", str(project)]) == 2
    assert "names" not in ran


def test_out_replaces_the_output_folder_relative_to_where_you_are(
    project: Path,
    ran: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    here = tmp_path / "here"
    here.mkdir()
    monkeypatch.chdir(here)

    code_of(["run", "-f", str(project), "config", "--out", "build"])

    assert ran["settings"].output_dir == (here / "build").resolve()


def test_replace_and_allowed_hosts_come_from_the_command_line_only(
    project: Path, ran: dict[str, Any]
) -> None:
    code_of(
        [
            "run",
            "-f",
            str(project),
            "config",
            "--replace",
            "--allow-host",
            "kasal.example.com",
            "--allow-host",
            "other.example.com",
        ]
    )

    assert ran["options"]["replace"] is True
    assert ran["options"]["allow_hosts"] == ("kasal.example.com", "other.example.com")
    assert ran["options"]["trust"] is False
    assert ran["options"]["enable_tools"] is False


def test_trust_and_enable_tools_are_passed_on_when_given(
    project: Path, ran: dict[str, Any]
) -> None:
    code_of(["run", "-f", str(project), "config", "--trust", "--enable-tools"])

    assert ran["options"]["trust"] is True
    assert ran["options"]["enable_tools"] is True


@pytest.mark.parametrize("flag", ["allow_host", "trust", "replace", "enable_tools"])
def test_the_four_switches_cannot_be_set_in_the_settings_file(
    project: Path, flag: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """A file taken from someone else must not be able to vouch for itself."""
    text = project.read_text()
    project.write_text(text.replace("version: 1\n", f"version: 1\n{flag}: true\n"))

    assert code_of(["validate", "-f", str(project)]) == cli.EXIT_CONFIG
    assert flag in capsys.readouterr().err


def test_a_refused_run_exits_2(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    """Nothing was started or changed: the command line has to change."""
    ran["outcomes"] = [
        RunOutcome("config", "", runner.REFUSED, "pass --replace to overwrite", ())
    ]

    assert code_of(["run", "-f", str(project), "config"]) == cli.EXIT_CONFIG
    assert "REFUSED" in capsys.readouterr().out


def test_a_deployed_server_needs_its_host_on_the_command_line(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    text = project.read_text()
    project.write_text(
        text.replace(
            "version: 1\n", "version: 1\nserver:\n  url: https://example.com\n"
        )
    )

    assert code_of(["run", "-f", str(project), "config"]) == cli.EXIT_CONFIG
    assert "--allow-host example.com" in capsys.readouterr().err
    assert "names" not in ran  # nothing was started

    named = ["--allow-host", "example.com"]
    assert code_of(["run", "-f", str(project), "config", *named]) == 0
    assert code_of(["validate", "-f", str(project), "config"]) == cli.EXIT_CONFIG
    assert code_of(["validate", "-f", str(project), "config", *named]) == 0


def test_json_carries_the_reason_when_nothing_was_started(
    project: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    """A script that reads stdout finds a reason whatever the exit code."""
    code = code_of(["run", "-f", str(project), "missing", "--json"])

    assert code == cli.EXIT_CONFIG
    answer = json.loads(capsys.readouterr().out)
    assert "missing" in answer["error"] or answer["problems"]
    assert isinstance(answer["problems"], list)


def test_json_carries_a_setup_error_too(
    tmp_path: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    code = code_of(["run", "-f", str(tmp_path / "absent.yml"), "config", "--json"])

    assert code == cli.EXIT_CONFIG
    answer = json.loads(capsys.readouterr().out)
    assert "absent.yml" in answer["error"] and answer["problems"] == []


def test_verbose_lets_the_app_log_through(project: Path, ran: dict[str, Any]) -> None:
    code_of(["run", "-f", str(project), "config", "--verbose"])

    assert ran["options"]["quiet"] is False


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, asyncio.CancelledError])
def test_an_interrupted_run_exits_130(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    interrupt: type[BaseException],
) -> None:
    """Ctrl-C arrives as KeyboardInterrupt, SIGTERM as a cancelled task."""

    async def run(*_args: Any, **_options: Any) -> list[RunOutcome]:
        raise interrupt()

    monkeypatch.setattr(runner, "run", run)

    assert code_of(["run", "-f", str(project), "config"]) == cli.EXIT_INTERRUPTED
    assert capsys.readouterr().err.strip() == "kasal: interrupted"


def test_a_setup_problem_found_while_running_exits_2(
    project: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from kasal.sdk.transport import TransportError

    async def run(*_args: Any, **_options: Any) -> list[RunOutcome]:
        raise TransportError("another kasal run is using .kasal")

    monkeypatch.setattr(runner, "run", run)

    assert code_of(["run", "-f", str(project), "config"]) == cli.EXIT_CONFIG
    assert "another kasal run is using" in capsys.readouterr().err


def test_an_unexpected_failure_shows_its_type_not_its_text(
    project: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The text of an error nobody foresaw can quote what the server was sent."""

    async def run(*_args: Any, **_options: Any) -> list[RunOutcome]:
        raise RuntimeError(f"request body was client_secret={SECRET}")

    monkeypatch.setattr(runner, "run", run)

    code = code_of(["run", "-f", str(project), "config"])

    err = capsys.readouterr().err
    assert code == cli.EXIT_RUN_FAILED
    assert err.count("\n") == 1
    assert "unexpected RuntimeError" in err and "--verbose" in err
    assert SECRET not in err


def test_verbose_shows_an_unexpected_failure_in_full(
    project: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def run(*_args: Any, **_options: Any) -> list[RunOutcome]:
        raise RuntimeError("the full story")

    monkeypatch.setattr(runner, "run", run)

    code_of(["run", "-f", str(project), "config", "--verbose"])

    err = capsys.readouterr().err
    assert "Traceback" in err and "the full story" in err
