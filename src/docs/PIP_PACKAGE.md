# Installing Kasal with pip

How to install the `kasal` package, what it puts on your machine, and how the wheel is built, tested and released. For platform operators, CI authors and anyone who runs Kasal outside Databricks Apps.

- [At a glance](#at-a-glance)
- [First run in 10 minutes](#first-run-in-10-minutes)
- [Before you begin](#before-you-begin)
- [Install](#install)
- [Verify the install](#verify-the-install)
- [Versions and upgrades](#versions-and-upgrades)
- [Uninstall](#uninstall)
- [Run the server with its UI](#run-the-server-with-its-ui)
- [Run without the UI](#run-without-the-ui)
- [Command reference](#command-reference)
- [How the wheel is put together](#how-the-wheel-is-put-together)
- [How the package is tested](#how-the-package-is-tested)
- [Build and publish](#build-and-publish)
- [Related](#related)

## At a glance

One wheel, one command, two ways to use it:

```mermaid
flowchart LR
    W["pip install kasal<br/>one wheel"] --> C{{"kasal"}}
    C -->|"kasal · kasal serve"| S["Server and UI<br/>one port, SQLite in ~/.kasal"]
    C -->|"kasal init · validate · run"| H["Headless runs<br/>no port, no UI"]
    W --> P["import kasal.sdk<br/>the same runs from Python"]
    S --> B["Browser: build and run<br/>crews and flows on the canvas"]
    H --> O["Files on disk<br/>out/&lt;run&gt;/…"]
    P --> O
```

Use this table to pick a mode:

| You want to | Use | Where it is described |
|---|---|---|
| Build crews and flows on a canvas, on your own machine | `kasal` (the server and its UI) | [Run the server with its UI](#run-the-server-with-its-ui) |
| Run exported crews or flows from a terminal, a script or CI | `kasal init`, `kasal validate`, `kasal run` | [Run Kasal without the UI](./headless-runs.md) |
| Start runs from your own Python code | `kasal.sdk` | [Python API](./headless-reference.md#python-api) |
| Migrate a Power BI model to metric views, and its report to an AI/BI dashboard, from a terminal | `kasal run config generate deploy` | [Power BI to metric views without the UI](./powerbi/03-migration-without-the-ui.md) |

## First run in 10 minutes

The shortest path from an empty folder to a Power BI migration run. Each step names the section with the detail.

1. Install into a Python 3.11 virtual environment ([Install](#install)):

   ```bash
   python3.11 -m venv .venv
   source .venv/bin/activate
   pip install kasal
   kasal --version
   ```

2. Scaffold the project and check it. Nothing is sent anywhere yet ([Verify the install](#verify-the-install)):

   ```bash
   kasal init pbi-migration
   cd pbi-migration
   kasal validate
   ```

   Warnings about the example ids are expected at this point. The last line is `OK: …` when nothing blocks.

3. Sign in to Databricks once, create the secret scope and store the Power BI credentials. The commands are in [Power BI to metric views without the UI](./powerbi/03-migration-without-the-ui.md#store-the-power-bi-credentials), and the prerequisites before them are in [before you begin](./powerbi/03-migration-without-the-ui.md#before-you-begin).

4. Replace the example ids under `variables` in `kasal.yml`, then check that every secret can be read:

   ```bash
   kasal validate --check-secrets
   ```

5. Propose the pipeline config, then generate and deploy the metric views. The deploy step is a dry run until you set a warehouse:

   ```bash
   kasal run config
   kasal run generate
   kasal run deploy
   ```

6. Set `warehouse_id` and change the deploy run's `dry_run: true` to `dry_run: false`, then run the whole migration as one command. After the views are created, the same command builds the AI/BI dashboard of the report (the deploy run's `dashboard: true`), and its last line names the dashboard with its workspace path and the coverage report:

   ```bash
   kasal run config generate deploy
   ```

Each command exits with `0` on success, `1` when a run did not succeed and `2` when nothing was started (see [the exit codes](#command-reference)). When a command fails, the message names the fix; the common ones are in the [troubleshooting table](./headless-runs.md#troubleshoot-a-run).

## Before you begin

You need:

- **Python 3.11.** The package declares `requires-python = ">=3.11,<3.12"`, so pip refuses to install it on 3.10 or 3.12.
- **pip, [uv](https://docs.astral.sh/uv/) or pipx** to install it.
- **The [Databricks CLI](https://docs.databricks.com/dev-tools/cli/)**, only for headless runs that sign in with a CLI profile or read a secret scope.

The package is tested on Linux (CI, `ubuntu-24.04`) and developed on macOS. Windows is not tested: the packager and the data-directory lock have a Windows branch, but nothing exercises them.

## Install

Install into a virtual environment, never into the system Python. The wheel pulls in the backend's full dependency list.

Install the published package with pip:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install kasal
```

Install it with uv:

```bash
uv venv --python 3.11
uv pip install kasal
```

Install it as a standalone command with pipx or `uv tool`:

```bash
pipx install --python python3.11 kasal
uv tool install --python 3.11 kasal
```

Install a wheel you built or were given, for example on a machine without access to a package index:

```bash
pip install dist/kasal-<version>-py3-none-any.whl
```

The table lists the install sources and when to use each:

| Source | Command | Use it when |
|---|---|---|
| Package index | `pip install kasal` | You want a released version |
| A wheel file | `pip install dist/kasal-<version>-py3-none-any.whl` | You built from a checkout, or you carry the wheel to another machine |
| A checkout | `python src/package_pip.py`, then install the wheel from `dist/` | You want unreleased changes; see [Build and publish](#build-and-publish) |

A checkout is always installed through a built wheel. The wheel places the backend under `kasal/_app` at build time, so an editable install (`pip install -e .`) does not produce a working `kasal` server. For development, run the backend from the checkout as the [developer guide](./DEVELOPER_GUIDE.md) describes.

### Install behind a package proxy or offline

pip and uv read the index from their usual settings (`PIP_INDEX_URL`, `UV_INDEX_URL`, or `pip.conf` / `uv.toml`). Kasal adds nothing to that.

For a machine with no index at all, collect the wheel and its dependencies on a connected machine with the same operating system and Python 3.11, then install from that folder:

```bash
pip download kasal==<version> -d wheelhouse/          # on the connected machine
pip install --no-index --find-links wheelhouse/ kasal # on the offline machine
```

### Install in CI

Install the pinned version in a Python 3.11 job, then call the headless commands. For a complete job, see [run in CI](./headless-runs.md#run-in-ci).

### Install on Databricks compute

Nothing in the package targets Databricks job or notebook compute, and it is not tested there. Two facts from the code matter if you try:

- The package needs Python 3.11 exactly, so it installs only on a runtime with that version.
- An in-process run starts a child process that imports the calling script again. This needs a script with a main guard, which a notebook cell is not. For more information, see [the main guard](./headless-reference.md#python-api).

To run crews on Databricks, deploy Kasal as a Databricks App and point headless runs at it with `server.url`. For more information, see [choose where Kasal runs](./headless-runs.md#choose-where-kasal-runs).

## Verify the install

Check the version, then scaffold and validate a headless project. None of the three commands starts the backend or needs credentials:

```bash
kasal --version                 # kasal <version>
kasal init /tmp/kasal-check     # writes kasal.yml, crews/ and flows/
kasal validate -f /tmp/kasal-check/kasal.yml
```

`kasal validate` ends with `OK: …` and exit code 0 on a fresh scaffold. It prints warnings, which do not block a run: the example ids are still in place, the example flows have approval gates, and the longer runs would outlast a CLI profile's token.

## Versions and upgrades

Kasal has one version number, `VERSION` in `src/backend/src/config/settings.py`. The root `pyproject.toml` states the same number, and that is the version of the wheel; `tests/unit/config/test_version.py` fails while the two disagree. `kasal --version` reads the number from the installed package's metadata. Versions are plain `X.Y.Z`. For how a version is changed and tagged, see [releasing a version](./continuous-integration.md#releasing-a-version).

Pin the version you tested with:

```bash
pip install kasal==<version>
```

Upgrade in place:

```bash
pip install --upgrade kasal
```

An upgrade replaces the package and leaves your data alone:

- **The server's data directory** (`~/.kasal`, or `--data-dir`) keeps its SQLite database. The app does not run migrations at startup; it creates missing tables and then runs the schema self-heal steps (`src/backend/src/db/self_heal/`), which add what a newer version needs to an existing database.
- **A headless project's data directory** (`.kasal` next to `kasal.yml`) is treated the same way. It holds nothing you cannot recreate: every run imports its crew or flow file again, updating what is there in place. Deleting it gives the next run a fresh database.
- **Your project files** (`kasal.yml`, `crews/`, `flows/`) are never touched by an upgrade. `kasal init` refuses to overwrite them unless you pass `--force`.
  So a changed default of the scaffold reaches new projects only. For example the scaffold's `deploy` and `benchmark_deploy` runs now have `timeout_minutes: 120` (was 30, too short to create a source layer of dozens of materialized views); raise it in a `kasal.yml` made before.

## Uninstall

Remove the package, then the data it created if you no longer need it:

```bash
pip uninstall kasal
rm -rf ~/.kasal            # the server's database and logs
rm -rf .kasal out          # a headless project's database, logs and run output
```

## Run the server with its UI

Start the backend and the built UI on one port:

```bash
export LOCAL_DEV_AUTH=true
kasal                    # UI and API on http://127.0.0.1:8000
```

Every API call needs an identity, and the `kasal` command does not set one. Without a proxy in front, export `LOCAL_DEV_AUTH=true` first so requests run as `dev@localhost`; otherwise every API call returns 401. Only do that while the server is bound to loopback: with `--host 0.0.0.0`, anyone who can reach the port acts as that user.

First boot creates `~/.kasal/kasal.db` (SQLite) and seeds the model and tool catalog. Logs go to `~/.kasal/logs`: the command defaults `LOG_DIR` to `<data dir>/logs`, and the app keeps a `LOG_DIR` that is already set. Change the bind address, port and data directory with flags:

```bash
kasal --host 127.0.0.1 --port 9000 --data-dir /srv/kasal
```

Every environment variable the app normally reads still applies; the command only sets defaults. Use PostgreSQL instead of SQLite like this:

```bash
DATABASE_TYPE=postgres POSTGRES_SERVER=… POSTGRES_USER=… POSTGRES_PASSWORD=… kasal
```

For the variables, see the [configuration reference](./CONFIGURATION.md).

## Run without the UI

Scaffold a project, check it, and run a crew. No port is opened and no UI is served:

```bash
kasal init my-project && cd my-project
kasal validate
kasal run config
```

A headless project is the crew and flow JSON files the UI exports, plus one settings file, `kasal.yml`, that names the runs and where credentials are read from. For the steps, see [run Kasal without the UI](./headless-runs.md); for every key and option, see the [headless reference](./headless-reference.md).

### Run many models with one command

A model list runs the same runs once per Power BI model:

```bash
kasal run config generate --models models.csv
kasal run config generate --models models.csv --resume
```

| Flag | What it does |
|---|---|
| `--models FILE` | A model list in a `.csv`, `.yaml` or `.yml` file, instead of `models` in `kasal.yml`. Each model has a name, a `workspace_id`, a `dataset_id` and variables of its own, and writes to `out/<run>/<model>/` |
| `--keep-going`, `--fail-fast` | Carry on after a failure, or stop at the first. A model list carries on by default; a command without one stops |
| `--parallel N` | Run N models side by side, at most 8. Only against a deployed Kasal (`server.url`): in-process the data directory serves one run at a time, so the models run one after another |
| `--resume` | Do not run again what succeeded in the last command |

The command prints one line per model and writes `out/<run>/summary.md` and `summary.json`: status, measures translated and untranslated, measures compared and the matching share, metric views deployed, time and error. It exits with `0` only when every model succeeded. The same is available from Python as `kasal.sdk.run(settings, names, models=..., keep_going=..., parallel=..., resume=...)`.

Each model gets crews of its own on the server, saved as `<crew name> [<model>]`, and they are kept there. As of 2026-12-07, a list of five models has run against a real Kasal server on `localhost` in remote mode, with model calls and the UC Metric View Generator in JSON mode: four models succeed and one fails with its reason in the summary, `--replace` updates the same crews, `--resume` runs only the failed model, and `--parallel 2` and `4` give the same files as the sequential run in less time (101 s, 61 s, 41 s). The same list also ran in-process. Not verified: a server deployed as a Databricks App behind the Apps proxy and its sign-in, and any run that calls Power BI. For the full list, see [verification status](./headless-runs.md#verification-status). For the keys and rules, see [model lists](./headless-reference.md#model-lists).

## Command reference

The package installs one command. Its first argument selects what it does:

| Command | What it does | Starts the backend |
|---|---|---|
| `kasal` | The server and the UI. Same as `kasal serve` | Yes |
| `kasal serve` | The server and the UI, named explicitly | Yes |
| `kasal init [DIR]` | Writes `kasal.yml`, the example crews and flows, and the `.gitignore` entries. Refuses a `crews/` or `flows/` that is a symbolic link | No |
| `kasal validate [RUN...]` | Checks `kasal.yml` and the files of its runs | No |
| `kasal run RUN...` | Runs crews or flows of `kasal.yml` | Yes for an in-process run; no when `server.url` names a deployed Kasal |

`kasal` and `kasal serve` take `--host`, `--port`, `--data-dir` and `--version`. With no command, or only flags, `kasal` starts the server, so `kasal --port 9000` works as it did before the other commands existed. A first word that is not a command is an error, so a typo such as `kasal runn config` never starts a server. `kasal --help` lists the commands, and each command takes `--help`.

The headless commands end with one of four exit codes:

| Exit code | Meaning | Returned by |
|---|---|---|
| `0` | Done; for `run`, every named run succeeded, for every model of a model list | `init`, `validate`, `run` |
| `1` | A run did not succeed, or a model of a model list did not | `run` |
| `2` | The configuration cannot be used, the command is unknown, or a run was refused; nothing was started or changed | `init`, `validate`, `run` |
| `130` | Interrupted with Ctrl-C or SIGTERM; the server is asked to stop the run first | `validate`, `run` |

For the options of each command, see the [headless reference](./headless-reference.md#commands).

## How the wheel is put together

The backend's top-level import package is `src` (thousands of `from src.…` imports), which must never be installed as a top-level module. The wheel therefore ships the app **under** the `kasal` package:

```text
kasal/
  cli.py                     # the `kasal` entry point
  sdk/                       # headless runs: settings, references, client, runner
  sdk/templates/kasal.yml    # what `kasal init` writes
  _examples/…                # the example crew and flow JSON files (src/docs/examples)
  _app/src/…                 # the backend, verbatim
  _app/frontend_static/…     # the built UI (vite output)
  _build_info.py             # the git commit the wheel was built from
```

Site-packages gains exactly one top-level name, `kasal`.

- **The server.** `kasal.cli` prepends `kasal/_app` to `sys.path`, imports `src.main:app`, mounts the UI as a `StaticFiles` fallback at `/` (real API routes win), and runs uvicorn. `import src` works only inside that process.
- **Headless runs.** `kasal.sdk` imports without the backend: `import kasal.sdk`, `kasal init` and `kasal validate` load only `pyyaml` and `httpx` besides the standard library. Only an in-process run puts `kasal/_app` on the path and imports the backend, for the duration of the run.

**Dependencies are pinned to the lock.** The root `pyproject.toml` declares no dependencies (`dynamic = ["dependencies"]`). When the wheel is built, `hatch_build.py` (root) writes `Requires-Dist` from `src/backend/uv.lock`: the backend's runtime dependency closure, each package as `name==version`, with the markers the lock records (for example `colorama==0.4.6; (os_name == 'nt') or (sys_platform == 'win32')`). The closure is computed by `packaging/lock_requirements.py` from the lock's dependency graph. It follows the backend's base dependencies and the extras it requests (`uvicorn[standard]`, `litellm[caching]`, `pydantic[email]`); dev and test groups are not read. A package reached through several conditional paths carries the markers of all of them, joined with `or`. A package from a git or path source stops the build, since `==` cannot name it.

The choice is exact pins, not `<next-major` bounds, because the pins are what the repository tests. Without them a fresh `pip install kasal` resolved newer releases than the lock (for example pandas 2.3.3 became 3.x and SQLAlchemy 2.0.55 became 2.1.x). The consequences:

- Upgrading Kasal means a new release with a new lock. `pip install --upgrade kasal` does not move the dependencies of an installed version.
- A pinned dependency can conflict with another package in the same environment. Install Kasal into its own virtual environment, or with `pipx` or `uv tool`, as [Install](#install) says.
- The lock is for Python 3.11, the only version the package supports.

Build-time facts are read from the checkout and recorded in the wheel:

- `kasal/_build_info.py` holds `GIT_COMMIT`, the short commit the wheel was built from (`-dirty` when a tracked file differed). An sdist build has no git and records `None`.
- `kasal run --results` names its result folder `<date>_<commit>` from that value. With no commit recorded it uses the installed version, `<date>_v<version>`, and the summary labels it `Kasal build: version 2.0.0` rather than as a commit.

## How the package is tested

The package lives in `packaging/kasal`, outside `src/backend`, and is covered at three levels:

| Level | What runs | Where |
|---|---|---|
| Unit tests | `src/backend/tests/unit/packaging/`, collected by the normal backend test run. A `conftest.py` there puts `packaging/` on `sys.path`, because the package is not installed in the backend's environment | `backend-tests` and `backend-coverage` CI jobs |
| The real backend, in-process | `tests/unit/packaging/test_sdk_local_app.py` boots the app through `kasal.sdk`, enables tools, imports an example crew and an example flow, and starts each. It needs no credentials: the runs end `FAILED` at the first model call | A separate step of the `backend-tests` CI job |
| Formatting, lint and types | `black`, `isort` and `ruff` on `packaging/` with the backend's configuration, and strict `mypy packaging/kasal` with no baseline | `backend-lint` CI job (`run_tests.py --lint-only`) |
| The installed wheel | The wheel is built, its file layout is checked, its `Requires-Dist` is compared with `uv.lock`, and it is installed into a clean environment where its requirements resolve from the index, and `kasal --version`, `kasal --help`, an import of every `kasal.sdk` module, the build commit, `kasal init` and `kasal validate` run. The smoke test gives the scaffold a warehouse id, because `benchmark_deploy` is a real deploy | `pip-package` CI job, and every `python src/package_pip.py` |

The in-process test boots the whole app twice and takes about 30 seconds, so the normal suite skips it unless `KASAL_SDK_LOCAL_APP_TEST=1` is set. Run it from `src/backend`:

```bash
KASAL_SDK_LOCAL_APP_TEST=1 .venv/bin/python -m pytest tests/unit/packaging/test_sdk_local_app.py -q
```

For the CI jobs, see [continuous integration](./continuous-integration.md#code-quality).

## Build and publish

Build the wheel from a checkout:

```bash
python src/package_pip.py --sdist    # wheel + sdist → dist/kasal-<version>*
uv publish dist/kasal-<version>*     # needs a PyPI token (UV_PUBLISH_TOKEN)
```

The packager does four things, in order:

1. Rebuilds the UI when `src/frontend_static` is missing or older than `src/frontend/src`, so a wheel never ships a stale UI. `--skip-frontend` packages what is there and warns.
2. Removes `__pycache__` directories from the backend tree.
3. Runs `uv build` at the repository root.
4. Smoke-tests the wheel as described under [how the package is tested](#how-the-package-is-tested). The smoke test needs `uv` and Python 3.11. `--skip-smoke` leaves it out and prints a warning.

The wheel's version is the root `pyproject.toml` version. Name the files when publishing: `dist/` keeps older builds, and PyPI refuses to re-upload a version it already has.

Kasal is published on PyPI as [`kasal`](https://pypi.org/project/kasal/). `dist/` and `src/frontend_static/` are gitignored build artifacts; the root `pyproject.toml` does not affect the Databricks App deploy (`src/deploy.py` stages the backend's own pyproject into its bundle).

## Related

- [Run Kasal without the UI](./headless-runs.md)
- [Headless reference](./headless-reference.md)
- [Quick start](./QUICK_START.md)
- [Configuration reference](./CONFIGURATION.md)
- [Continuous integration](./continuous-integration.md)

Back to the [documentation hub](./README.md).
