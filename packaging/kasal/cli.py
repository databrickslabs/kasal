"""The `kasal` command: the server with its UI, or runs without either.

    kasal                       the server and bundled UI (as `kasal serve`)
    kasal init [DIR]            scaffold a headless project: kasal.yml + examples
    kasal validate [RUN...]     check kasal.yml and its crew / flow files
    kasal run RUN...            run crews / flows of kasal.yml, no UI, no port

`kasal` with no command — and with the flags it always had (`--host`, `--port`,
`--data-dir`, `--version`) — starts the server exactly as before; the commands
were added beside it, not in front of it.

Server defaults are chosen for someone who just ran `pip install kasal`:
SQLite in ~/.kasal (the directory Kasal's memory stores already use), logs
beside it, auto-seeded catalog on first boot, UI and API on one port. Every
environment variable the app normally reads still applies — the CLI only sets
defaults, never overrides — so pointing it at PostgreSQL is
`DATABASE_TYPE=postgres POSTGRES_SERVER=… kasal`.

Exit codes of the headless commands: 0 done, 1 a run did not succeed,
2 the configuration cannot be used or a run was refused (nothing was started
or changed), 130 interrupted (Ctrl-C or SIGTERM).

`kasal run` writes progress to stderr, one line at a time, and the result to
stdout (a table, or JSON with `--json`), so the result can be piped.

With a model list (`models:` in the settings file, or `--models FILE`) every
run is executed once per model, carrying on after a model that fails
(`--fail-fast` stops instead), and the exit code is 0 only when every model
succeeded. `--parallel N` runs N models side by side on a deployed server;
`--resume` does not run again what succeeded in the last command.

With a run named `benchmark` among the runs, `--results DIR` records what it
translated, per model, and `--compare-to DIR` gates that against an earlier
result: a regression is printed to stderr and the exit code is 1.

Four switches exist on the command line only, never in the settings file or
the environment: `--allow-host`, `--trust`, `--replace`, `--enable-tools`.
Each lets a run do something a settings file taken from someone else must not
be able to decide for itself.
"""

import argparse
import asyncio
import dataclasses
import json
import os
import shutil
import sys
import traceback
from pathlib import Path
from typing import Any, Callable, Sequence

_PACKAGE_DIR = Path(__file__).resolve().parent
_APP_DIR = _PACKAGE_DIR / "_app"
_TEMPLATE = _PACKAGE_DIR / "sdk" / "templates" / "kasal.yml"

EXIT_OK = 0
EXIT_RUN_FAILED = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130

SETTINGS_FILE = "kasal.yml"
_COMMANDS = ("serve", "init", "validate", "run")
_COMMAND_HELP = """\
commands:
  kasal [serve]     the server and bundled UI (this command; the default)
  kasal init        scaffold a headless project: kasal.yml and example crews
  kasal validate    check kasal.yml and its crew / flow files, starting nothing
  kasal run         run crews / flows of kasal.yml without the UI

Each command takes --help. Options go after the command: kasal run -f FILE RUN
"""
# What `kasal init` keeps out of git: the local database (it holds the tool
# settings of imported crews, credentials included) and the run output.
_IGNORED = (".kasal/", "out/")
_GITIGNORE_HEADER = "# Kasal headless: local database and logs, and run output"


def _version() -> str:
    return f"kasal {__import__('kasal').__version__}"


# --------------------------------------------------------------------------
# serve
# --------------------------------------------------------------------------


def _serve_parser(prog: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=prog,
        description="Run the Kasal server (API + bundled UI).",
        epilog=_COMMAND_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--host", default="127.0.0.1", help="Bind address (default: 127.0.0.1)"
    )
    parser.add_argument("--port", type=int, default=8000, help="Port (default: 8000)")
    parser.add_argument(
        "--data-dir",
        default=os.path.expanduser("~/.kasal"),
        help="Where the SQLite database and logs live (default: ~/.kasal)",
    )
    parser.add_argument("--version", action="version", version=_version())
    return parser


def _serve(argv: Sequence[str], prog: str = "kasal") -> int:
    parser = _serve_parser(prog)
    args, extra = parser.parse_known_args(list(argv))
    if extra:
        # `kasal -f kasal.yml run config`: a command that is not the first word.
        if any(word in _COMMANDS for word in extra):
            return _fail(
                "the command comes first, its options after it: "
                "kasal run -f FILE RUN (see kasal --help)"
            )
        parser.error(f"unrecognized arguments: {' '.join(extra)}")

    data_dir = Path(args.data_dir).expanduser()
    (data_dir / "logs").mkdir(parents=True, exist_ok=True)

    # Defaults only — anything already in the environment wins.
    os.environ.setdefault("DATABASE_TYPE", "sqlite")
    os.environ.setdefault("SQLITE_DB_PATH", str(data_dir / "kasal.db"))
    os.environ.setdefault("LOG_DIR", str(data_dir / "logs"))

    # The backend's top-level import package is `src`; it ships inside this
    # package (kasal/_app) and becomes importable HERE, for this process only.
    sys.path.insert(0, str(_APP_DIR))

    import uvicorn

    from src.main import app

    static_dir = _APP_DIR / "frontend_static"
    if (static_dir / "index.html").exists():
        from fastapi.staticfiles import StaticFiles

        # Mounted last, at "/": FastAPI tries real routes first, so the API
        # keeps every path it owns and the UI gets the rest (html=True serves
        # index.html for the SPA).
        app.mount(
            "/", StaticFiles(directory=str(static_dir), html=True), name="kasal-ui"
        )

    print(f"Kasal:    http://{args.host}:{args.port}")
    print(f"API docs: http://{args.host}:{args.port}/api-docs")
    print(f"Data:     {data_dir}")
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return EXIT_OK


# --------------------------------------------------------------------------
# init
# --------------------------------------------------------------------------


#: Where `kasal init` puts the example data files the example crews refer to.
REFERENCE_FOLDER = "reference"


def examples_dir() -> Path:
    """The example crew and flow JSON files.

    A wheel carries them as ``kasal/_examples``; a source checkout has them
    where the documentation keeps them, ``src/docs/examples``.
    """
    packaged = _PACKAGE_DIR / "_examples"
    if packaged.is_dir():
        return packaged
    return _PACKAGE_DIR.parents[1] / "src" / "docs" / "examples"


def _scaffold_plan(target: Path) -> list[tuple[Path, Path]]:
    """(source, destination) of every file `kasal init` writes, bar .gitignore."""
    examples = examples_dir()
    plan = [(_TEMPLATE, target / SETTINGS_FILE)]
    plan += [
        (path, target / "crews" / path.name)
        for path in sorted(examples.glob("crew_*.json"))
    ]
    plan += [
        (path, target / "flows" / path.name)
        for path in sorted(examples.glob("flow_*.json"))
    ]
    # The sample data the example crews name (a Genie configuration, a report
    # references answer): not definitions, so beside them rather than among them.
    plan += [
        (path, target / REFERENCE_FOLDER / path.name)
        for path in sorted(examples.glob("*.json"))
        if not path.name.startswith(("crew_", "flow_"))
    ]
    return plan


def _ignore(target: Path) -> str:
    """Make sure git ignores the local database and the run output.

    An existing .gitignore is kept and only extended: `.kasal/` holds the
    credentials of imported crews, so it must not become committable because a
    project already had a .gitignore of its own. Returns what to tell the user.
    """
    gitignore = target / ".gitignore"
    if gitignore.is_symlink():
        return f"{gitignore} is a link and was left alone: add {', '.join(_IGNORED)}"
    existing = gitignore.read_text(encoding="utf-8") if gitignore.exists() else ""
    present = {line.strip() for line in existing.splitlines()}
    missing = [entry for entry in _IGNORED if entry not in present]
    if not missing:
        return ""
    separator = "" if not existing or existing.endswith("\n") else "\n"
    block = "\n".join([_GITIGNORE_HEADER, *missing]) + "\n"
    gitignore.write_text(existing + separator + block, encoding="utf-8")
    verb = "Added" if existing else "Wrote .gitignore with"
    return f"{verb} {', '.join(missing)}" + (" to .gitignore" if existing else "")


def _init(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="kasal init",
        description=(
            "Scaffold a headless project: kasal.yml and the example crews and "
            "flows of the Power BI to UC Metric View pipeline."
        ),
    )
    parser.add_argument(
        "dir", nargs="?", default=".", help="Folder to write into (default: here)"
    )
    parser.add_argument(
        "--force", action="store_true", help="Overwrite files that already exist"
    )
    args = parser.parse_args(list(argv))

    target = Path(args.dir).expanduser().resolve()
    plan = _scaffold_plan(target)
    if len(plan) == 1:
        return _fail(f"no example crews found in {examples_dir()}")
    # Never through a link: `crews` pointing somewhere else would have the
    # example files written (and with --force, files there overwritten) outside
    # the folder that was named.
    linked = sorted(
        {
            destination.parent.name
            for _, destination in plan
            if destination.parent != target and destination.parent.is_symlink()
        }
    )
    if linked:
        return _fail(
            f"{', '.join(f'{target / name}' for name in linked)} is a symbolic "
            "link — the example files are only written into a real folder; "
            "remove the link or choose another folder"
        )
    existing = [
        destination
        for _, destination in plan
        if destination.exists() or destination.is_symlink()
    ]
    if existing and not args.force:
        shown = ", ".join(str(path.relative_to(target)) for path in existing[:3])
        more = f" and {len(existing) - 3} more" if len(existing) > 3 else ""
        return _fail(f"{target} already has {shown}{more} — pass --force to overwrite")

    for source, destination in plan:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.is_symlink():
            # Replace the link itself; writing through it would overwrite
            # whatever file it points to, outside this folder.
            destination.unlink()
        shutil.copyfile(source, destination)
    ignored = _ignore(target)

    crews = sum(1 for _, d in plan if d.parent.name == "crews")
    flows = sum(1 for _, d in plan if d.parent.name == "flows")
    samples = sum(1 for _, d in plan if d.parent.name == REFERENCE_FOLDER)
    print(
        f"Wrote {SETTINGS_FILE}, {crews} crews, {flows} flows and {samples} "
        f"sample data file(s) ({REFERENCE_FOLDER}/) to {target}"
    )
    if ignored:
        print(ignored)
    print("Next:")
    print(
        f"  1. Edit {SETTINGS_FILE}: the variables, and the secret scope and its keys."
    )
    print("  2. Store the credentials in that scope: databricks secrets put-secret …")
    print("  3. kasal validate")
    print("  4. kasal run config")
    return EXIT_OK


# --------------------------------------------------------------------------
# validate / run
# --------------------------------------------------------------------------


def _settings_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "-f",
        "--file",
        default=SETTINGS_FILE,
        help=f"Settings file (default: {SETTINGS_FILE} in the current folder)",
    )
    parser.add_argument(
        "--var",
        action="append",
        default=[],
        metavar="NAME=VALUE",
        help=(
            "Set or override a variable of the file; repeatable. true and false "
            "are read as booleans and plain numbers (12, -3, 0.5) as numbers; "
            "everything else stays text, 007 and 2024_01 included"
        ),
    )
    parser.add_argument(
        "--models",
        default="",
        metavar="FILE",
        help=(
            "A model list (.csv, .yaml or .yml), used instead of `models:` in the "
            "settings file: every run is executed once per model, with that "
            "model's variables, into <output_dir>/<run>/<model>/. CSV: a header "
            "row; the columns name, workspace_id and dataset_id are those "
            "fields, every other column is a variable. Relative to the current "
            "folder"
        ),
    )
    parser.add_argument(
        "--allow-host",
        action="append",
        default=[],
        metavar="HOST",
        help=(
            "Confirm the host of server.url; repeatable. Required for a server "
            "that is not on this machine: the run and its credentials are sent "
            "there, and the address may come from a file or an environment "
            "variable you did not write"
        ),
    )
    parser.add_argument(
        "--trust",
        action="store_true",
        help=(
            "Allow what only a file you wrote or reviewed should do: a crew "
            "that executes code it writes, an environment variable or local "
            "file put into inputs, a file read from outside the project, an "
            "address in a crew file on a tool that receives a credential. "
            "Without it such a run is refused"
        ),
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help=(
            "Show the full error and, for an in-process run, the app's own log. "
            "Neither is masked: they can show credentials. Not for a shared CI log"
        ),
    )


def _scalar(text: str) -> Any:
    """A `--var` value: a boolean or a plain number where it is one, else text
    (`kasal.sdk.models.scalar` says why nothing else is converted)."""
    from kasal.sdk.models import scalar

    return scalar(text)


def _load(args: argparse.Namespace) -> Any:
    """The settings file with what the command line sets: `--var`, `--models`."""
    from kasal.sdk.models import load_models
    from kasal.sdk.settings import load_settings

    settings = load_settings(Path(args.file), variables=_variables(args.var))
    if args.models:
        settings = dataclasses.replace(settings, models=load_models(Path(args.models)))
    return settings


def _variables(pairs: Sequence[str]) -> dict[str, Any]:
    from kasal.sdk.settings import SettingsError

    variables: dict[str, Any] = {}
    for pair in pairs:
        name, separator, value = pair.partition("=")
        if not separator or not name.strip():
            raise SettingsError(f"--var {pair!r} must be NAME=VALUE")
        variables[name.strip()] = _scalar(value)
    return variables


def _report(problems: Sequence[Any]) -> int:
    """Print validation findings to stderr; the count of those that block a run."""
    for problem in problems:
        print(problem, file=sys.stderr, flush=True)
    return sum(1 for problem in problems if problem.blocking)


def _refused(message: str, problems: Sequence[Any] = (), *, as_json: bool) -> int:
    """Exit 2. With `--json` the reason is on stdout as well, so a script that
    reads the result finds one whatever the exit code."""
    if as_json:
        print(
            json.dumps(
                {"error": message, "problems": [str(p) for p in problems]}, indent=2
            )
        )
    return _fail(message)


def _validate(argv: Sequence[str]) -> int:
    from kasal.sdk import runner
    from kasal.sdk.dashboard_chain import chained

    parser = argparse.ArgumentParser(
        prog="kasal validate",
        description=(
            "Check the settings file and the crew / flow files of its runs "
            "without starting anything. Runs are checked in the order given: a "
            "run may read a file that a run before it writes."
        ),
    )
    parser.add_argument(
        "runs", nargs="*", metavar="RUN", help="Runs to check (default: all)"
    )
    parser.add_argument(
        "--check-secrets",
        action="store_true",
        help="Also read each referenced secret once (signs in to Databricks)",
    )
    _settings_arguments(parser)
    # Intermixed: `kasal run a --var k=v b` names two runs, not one.
    args = parser.parse_intermixed_args(list(argv))

    def command() -> int:
        settings = _load(args)
        problems = runner.validate(
            settings,
            args.runs,
            check_secrets=args.check_secrets,
            trust=args.trust,
            allow_hosts=tuple(args.allow_host),
        )
        blocking = _report(problems)
        if blocking:
            return _fail(f"{blocking} problem(s) in {settings.path}")
        checked = chained(settings, args.runs)[0] or list(settings.runs)
        models = f" for {len(settings.models)} model(s)" if settings.models else ""
        print(f"OK: {', '.join(checked) or 'no runs'}{models} ({settings.path})")
        return EXIT_OK

    # Nothing runs here, so a failure nobody foresaw is a problem with the setup.
    return _guarded(command, args.verbose, unexpected=EXIT_CONFIG)


def _progress(line: str) -> None:
    """One progress line, at once: a CI log must show a three-hour run moving."""
    print(line, file=sys.stderr, flush=True)


def _run(argv: Sequence[str]) -> int:
    from kasal.sdk import runner
    from kasal.sdk.benchmark import hook as benchmark
    from kasal.sdk.dashboard_chain import chained
    from kasal.sdk.models import MAX_PARALLEL

    parser = argparse.ArgumentParser(
        prog="kasal run",
        description=(
            "Run crews / flows of the settings file without the UI: in-process, "
            "or on the server named under server.url. Runs execute in the order "
            "given and stop at the first that does not succeed. With a model "
            "list (models: in the settings file, or --models) each run is "
            "executed once per model, carrying on after a model that fails, and "
            "a summary is written to <output_dir>/<run>/summary.md. Progress "
            "goes to stderr, the result to stdout."
        ),
    )
    parser.add_argument(
        "runs", nargs="+", metavar="RUN", help="Runs to execute, in order"
    )
    parser.add_argument(
        "--out",
        default="",
        metavar="DIR",
        help=(
            "Write output here instead of output_dir. Relative to the current "
            "folder (output_dir in the file is relative to the file)"
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the result as JSON on stdout instead of a table",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help=(
            "On a deployed server: overwrite a crew or flow that is already "
            "saved there under the same name. Without it the run is refused "
            "and nothing is changed. (In-process runs always replace: the data "
            "is the project's.)"
        ),
    )
    parser.add_argument(
        "--enable-tools",
        action="store_true",
        help=(
            "On a deployed server: switch on, for the whole workspace, the "
            "tools the run's crews use and that are not enabled there (needs "
            "an admin). Without it the run is refused and names them. "
            "(In-process runs always enable them.)"
        ),
    )
    after_failure = parser.add_mutually_exclusive_group()
    after_failure.add_argument(
        "--keep-going",
        dest="keep_going",
        action="store_const",
        const=True,
        default=None,
        help=(
            "Carry on after a run that does not succeed. A run that reads the "
            "output of a failed run is skipped. The default for a model list"
        ),
    )
    after_failure.add_argument(
        "--fail-fast",
        dest="keep_going",
        action="store_const",
        const=False,
        help=(
            "Stop at the first run that does not succeed; nothing more is "
            "started, for any model. The default without a model list"
        ),
    )
    parser.add_argument(
        "--parallel",
        type=int,
        default=1,
        metavar="N",
        help=(
            f"With a model list on a deployed server: run N models side by side "
            f"(default 1, at most {MAX_PARALLEL}; each run calls Power BI, which "
            "throttles). In-process the models always run one after another: "
            "the data folder serves one run at a time"
        ),
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help=(
            "With a model list: do not run again what succeeded in the last "
            "command (read from <output_dir>/<run>/summary.json); run the rest"
        ),
    )
    _settings_arguments(parser)
    benchmark.add_arguments(parser)
    # Intermixed: `kasal run a --var k=v b` names two runs, not one.
    args = parser.parse_intermixed_args(list(argv))

    def command() -> int:
        settings = _load(args)
        if args.out:
            settings = dataclasses.replace(
                settings, output_dir=Path(args.out).expanduser().resolve()
            )
        # Before anything starts: a benchmark flag that cannot work is exit 2.
        recording = benchmark.prepare(args, args.runs, settings)
        problems = runner.validate(
            settings,
            args.runs,
            trust=args.trust,
            allow_hosts=tuple(args.allow_host),
        )
        blocking = _report(problems)
        if blocking:
            return _refused(
                f"{blocking} problem(s) in {settings.path}; nothing was started",
                [problem for problem in problems if problem.blocking],
                as_json=args.json,
            )
        options: dict[str, Any] = {}
        if settings.models or args.parallel != 1 or args.resume:
            # Only when asked for: a plain command calls `run` as it always did.
            options = {"parallel": args.parallel, "resume": args.resume}
        if args.keep_going is not None:
            options["keep_going"] = args.keep_going
        outcomes = asyncio.run(
            runner.run(
                settings,
                args.runs,
                on_event=_progress,
                quiet=not args.verbose,
                replace=True if args.replace else None,
                allow_hosts=tuple(args.allow_host),
                trust=args.trust,
                enable_tools=args.enable_tools,
                **options,
            )
        )
        # A refused run started nothing and changed nothing: the command line
        # has to change, which is what exit code 2 says.
        refused = any(outcome.status == runner.REFUSED for outcome in outcomes)
        # With the dashboard steps a deploy run adds (`dashboard: true`).
        names = chained(settings, args.runs)[0]
        if settings.models:
            succeeded = _report_models(settings, names, outcomes, args.json)
        else:
            succeeded = _report_runs(settings, names, outcomes, args.json)
        if recording is not None and not refused:
            # With --json, stdout is the result alone: the benchmark lines go
            # to stderr with the progress.
            recorded = benchmark.finish(
                recording,
                settings,
                args.runs,
                outcomes,
                say=_progress if args.json else print,
                warn=_progress,
            )
            succeeded = succeeded and recorded
        if succeeded:
            return EXIT_OK
        return EXIT_CONFIG if refused else EXIT_RUN_FAILED

    return _guarded(
        command, args.verbose, unexpected=EXIT_RUN_FAILED, as_json=args.json
    )


def _report_runs(
    settings: Any, names: Sequence[str], outcomes: Sequence[Any], as_json: bool
) -> bool:
    """Print the result of a plain command; whether every run succeeded."""
    done = {outcome.name for outcome in outcomes}
    not_run = [name for name in names if name not in done]
    succeeded = all(outcome.ok for outcome in outcomes) and not not_run
    if as_json:
        result = {
            "ok": succeeded,
            "output_dir": str(settings.output_dir),
            "runs": [outcome.as_dict() for outcome in outcomes],
            "skipped": not_run,
        }
        print(json.dumps(result, indent=2))
        return succeeded
    for outcome in outcomes:
        run_id = outcome.execution_id or "-"
        print(f"{outcome.name:<16} {outcome.status:<22} {run_id}")
    for name in not_run:
        print(f"{name:<16} {'SKIPPED':<22} -")
    _print_dashboards(outcomes)
    if succeeded:
        print(f"Output: {settings.output_dir}")
    return succeeded


def _report_models(
    settings: Any, names: Sequence[str], outcomes: Sequence[Any], as_json: bool
) -> bool:
    """Print the result of a model list; whether every model succeeded."""
    from kasal.sdk.outcomes import model_results
    from kasal.sdk.summary import SUMMARY_MD, table

    results = model_results(outcomes, names, [m.name for m in settings.models])
    succeeded = all(result.ok for result in results)
    failed = [result.model for result in results if not result.ok]
    summaries = [
        str(path)
        for path in (settings.output_dir / name / SUMMARY_MD for name in names)
        if path.is_file()
    ]
    if as_json:
        printed = {
            "ok": succeeded,
            "output_dir": str(settings.output_dir),
            "models": [result.as_dict() for result in results],
            "failed": failed,
            "summaries": summaries,
        }
        print(json.dumps(printed, indent=2))
        return succeeded
    for line in table(outcomes):
        print(line)
    for result in results:
        if not result.runs:
            print(f"{result.model}: {result.error}")
    _print_dashboards(outcomes)
    print(
        f"{len(results) - len(failed)} of {len(results)} model(s) succeeded"
        + (f"; failed: {', '.join(failed)}" if failed else "")
    )
    for path in summaries:
        print(f"Summary: {path}")
    return succeeded


def _print_dashboards(outcomes: Sequence[Any]) -> None:
    """One line per dashboard the command created: name, path, link, coverage."""
    for outcome in outcomes:
        if outcome.dashboard is not None:
            who = f"{outcome.model}: " if outcome.model else ""
            print(who + outcome.dashboard.line())


def _fail(message: str) -> int:
    print(f"kasal: {message}", file=sys.stderr, flush=True)
    return EXIT_CONFIG


def _guarded(
    command: Callable[[], int],
    verbose: bool,
    *,
    unexpected: int,
    as_json: bool = False,
) -> int:
    """Run a headless command; a configuration error is one line and exit 2.

    An error nobody foresaw is reported by its type only: its text can quote
    what the server was sent, and that includes credentials. `--verbose` shows
    it in full, for the person at the terminal who asked.
    """
    from kasal.sdk.definitions import DefinitionError
    from kasal.sdk.secrets import ResolutionError
    from kasal.sdk.settings import SettingsError
    from kasal.sdk.transport import TransportError

    # A transport error (data directory in use, no Databricks profile, a server
    # host that was not confirmed) is something to fix in the setup, like the others.
    try:
        return command()
    except (SettingsError, DefinitionError, ResolutionError, TransportError) as error:
        if verbose:
            traceback.print_exc()
        return _refused(str(error), as_json=as_json)
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("kasal: interrupted", file=sys.stderr, flush=True)
        return EXIT_INTERRUPTED
    except Exception as error:  # noqa: BLE001 — the CLI boundary: one line, not a trace
        if verbose:
            traceback.print_exc()
        print(
            f"kasal: unexpected {type(error).__name__} — run again with --verbose "
            "to see it in full",
            file=sys.stderr,
            flush=True,
        )
        return unexpected


# --------------------------------------------------------------------------
# entry point
# --------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> None:
    """Dispatch on the first argument; no command (or only flags) is `serve`."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    first = arguments[0] if arguments else ""
    if first == "init":
        code = _init(arguments[1:])
    elif first == "validate":
        code = _validate(arguments[1:])
    elif first == "run":
        code = _run(arguments[1:])
    elif first == "serve":
        code = _serve(arguments[1:], prog="kasal serve")
    elif first and not first.startswith("-"):
        # `kasal runn config` must not start a server on a typo.
        code = _fail(
            f"unknown command {first!r} — the commands are "
            f"{', '.join(_COMMANDS)} (see kasal --help)"
        )
    else:
        code = _serve(arguments)
    if code:
        sys.exit(code)


if __name__ == "__main__":
    main()
