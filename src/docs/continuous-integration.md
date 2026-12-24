# Continuous integration

The GitHub Actions workflows in `.github/workflows/`, what each job checks, which checks fail a pull request and which only report, and how to run the same checks locally.

- [Workflows at a glance](#workflows-at-a-glance)
- [Code quality](#code-quality)
- [Security scanning](#security-scanning)
- [Dependency updates](#dependency-updates)
- [Run the checks locally](#run-the-checks-locally)
- [Ratchets](#ratchets)
- [Report-only checks and their follow-ups](#report-only-checks-and-their-follow-ups)
- [Releasing a version](#releasing-a-version)

## Workflows at a glance

Every workflow runs on pull requests, on pushes to `main` and on manual dispatch; the security workflows also run weekly. All of them check out the code with `persist-credentials: false`, pin third-party actions to full commit SHAs, and run on `ubuntu-24.04` rather than `ubuntu-latest`, so a runner-image change (`ubuntu-latest` becomes Ubuntu 26.04 on 2026-10-19) happens when someone moves the pin, not on its own.

The workflows are:

| Workflow | File | Jobs | Schedule |
|---|---|---|---|
| Code Quality | `quality.yml` | `backend-tests`, `backend-coverage`, `backend-lint`, `pip-package`, `migrations`, `frontend`, `frontend-coverage` | None |
| CodeQL | `codeql.yml` | `analyze` (Python, JavaScript/TypeScript) | Mondays 05:30 UTC |
| Secret Scan | `secret-scan.yml` | `gitleaks` | Mondays 05:00 UTC |
| Dependency Audit | `dependency-audit.yml` | `lockfile-hygiene`, `python-cve`, `npm-cve` | Mondays 06:00 UTC |

Dependabot (`.github/dependabot.yml`) is configuration, not a workflow; see [Dependency updates](#dependency-updates).

## Code quality

`quality.yml` runs seven independent jobs, so a failing test does not hide lint feedback.

The jobs are:

| Job | What it runs | Gates |
|---|---|---|
| `backend-tests` | `uv sync --frozen`, then `run_tests.py --parallel 4 --skip-lint` on Python 3.11, without coverage (40-minute timeout). A second step sets `KASAL_SDK_LOCAL_APP_TEST=1` and runs `tests/unit/packaging/test_sdk_local_app.py`, which boots the real backend in-process through the pip package; it runs even when the first step failed | Yes |
| `backend-coverage` | The same suite under branch coverage: `run_tests.py --parallel 4 --skip-lint --coverage` (75-minute timeout). Uploads `src/backend/tests/.artifacts/coverage.xml` | Yes: fails below `fail_under = 80` in `[tool.coverage.report]` in `src/backend/pyproject.toml` (85% measured on 2026-09-27) |
| `backend-lint` | Step 1, `run_tests.py --lint-only`: `black --check`, `isort --check-only`, `ruff check`, `check_types.py` (mypy, no new errors against `mypy-baseline.json`), strict `mypy` on `packaging/kasal` with no baseline, and `lint-imports` (the architecture contracts). `black`, `isort` and `ruff` run a second time on the pip package in `packaging/`, each as its own call with the backend's `pyproject.toml` named explicitly. The type stubs mypy needs, such as `types-psutil`, are in the `dev` dependency group, so `uv sync --frozen` installs them. Step 2, `pytest tests/unit/architecture`: the architecture tests and the shrink-only [ratchets](#ratchets) (file and function size, ruff rule counts, env reads, HTTP exception text). The size ratchet also covers `src/frontend/src`, so a frontend-only change can fail this backend check | Yes |
| `pip-package` | Writes a placeholder `src/frontend_static/index.html`, then `python src/package_pip.py --skip-frontend`: builds the wheel, checks its file layout (one top-level package, the backend, the example crews and the settings template inside), installs it into a clean Python 3.11 environment and runs `kasal --version`, `kasal --help`, an import of every `kasal.sdk` module, `kasal init` and `kasal validate` from the installed package (10-minute timeout) | Yes |
| `migrations` | On a `pgvector/pgvector:pg16` service: exactly one Alembic head; `init_db()` builds the app schema on an empty PostgreSQL; the self-heal tests (`tests/unit/db/self_heal`) on that PostgreSQL, including a heal step forced to fail inside `create_all`'s transaction; `alembic upgrade head` from empty | The first three gate. The upgrade step is report-only (`continue-on-error`) |
| `frontend` | Node 22: `npm ci`, `npm run test:run -- --testTimeout=30000` (Vitest), `npm run lint -- --max-warnings <N>` (ESLint), `npm run build` (`tsc -b` and `vite build`) | Yes. ESLint errors fail the job, and so do warnings above the ceiling in `quality.yml`; lower the ceiling when you fix warnings, never raise it (see [ratchets](#ratchets)) |
| `frontend-coverage` | `vitest run --coverage` with `VITEST_COVERAGE_REPORT_ONLY=1`, which drops the per-path thresholds in `vitest.config.ts`. Uploads `coverage/` | No: the job is `continue-on-error` |

The pip package (`packaging/kasal`: the `kasal` command and `kasal.sdk`) lives outside `src/backend`, so three jobs cover it between them. Its unit tests are in `src/backend/tests/unit/packaging/` and run with the backend suite in `backend-tests` and `backend-coverage`; `backend-lint` formats, lints and type-checks it; `pip-package` proves that the built wheel installs and that the headless commands run from it. The job does not build the real UI, which the smoke test never serves. The in-process boot test is a step of `backend-tests` and not of `pip-package`, because it needs the backend's environment: it enables tools, imports an example crew and an example flow and starts each without credentials, so the runs end `FAILED` at the first model call. For more information, see [how the package is tested](./PIP_PACKAGE.md#how-the-package-is-tested).

The `migrations` job exists because the app does not run Alembic at startup. It builds its schema with `init_db()` (`create_all` plus the self-heal steps in `src/backend/src/db/self_heal/`), and the unit tests run on SQLite, so this job is the check that the models build a working schema on PostgreSQL. The self-heal step sets `KASAL_TEST_POSTGRES_URL`; without it the PostgreSQL cases skip, which is how they run everywhere else. Run them locally against any PostgreSQL with pgvector and a role that may create databases (each test creates and drops its own).

## Security scanning

**CodeQL** runs static analysis for Python and for JavaScript/TypeScript with `build-mode: none`. Findings appear under **Security > Code scanning** on GitHub.

**Secret Scan** runs the gitleaks CLI (a pinned version, verified by SHA-256) with `--redact`:

- On a pull request or push it scans only the commits the change adds, and a finding fails the job.
- On the weekly schedule or a manual run it scans the whole history. That scan is report-only for now, because the full history still has unreviewed historical hits.

**Dependency Audit** has three jobs:

- `lockfile-hygiene` fails if `src/backend/uv.lock` or `src/frontend/package-lock.json` references an internal package proxy. Committed lockfiles must use public registries so the Databricks Apps build can install.
- `python-cve` runs `uv lock --check` (the lock must match `pyproject.toml`), then `pip-audit` over the exported, locked dependencies. Advisories with no fixed release are ignored by ID in the workflow; their exposure is described in [validation and security](./VALIDATION_AND_SECURITY.md).
- `npm-cve` runs `npm ci` (the lock must be consistent) and `npm audit --audit-level=high`.

## Dependency updates

Dependabot proposes updates every Monday for three ecosystems:

- GitHub Actions: all updates grouped into one pull request.
- `uv` in `src/backend`: minor and patch updates grouped into one pull request; majors arrive one per pull request.
- `npm` in `src/frontend`: the same grouping as `uv`.

Dependabot proposes fixes; the Dependency Audit workflow detects the vulnerabilities.

## Run the checks locally

Run the backend checks from `src/backend`:

```bash
uv sync --frozen
uv run python run_tests.py --lint-only   # what backend-lint runs
uv run pytest -q tests/unit/architecture # architecture tests and ratchets (also in backend-lint)
uv run python run_tests.py --skip-lint   # tests only, parallel by default
uv run python run_tests.py --skip-lint --coverage --html-coverage
uv run python run_tests.py               # tests, then every lint step
```

Coverage reports go to `src/backend/tests/.artifacts/` (`coverage.xml`, and `coverage_html/` with `--html-coverage`). That is the only directory where the test run's pollution guard in `tests/conftest.py` allows new files, so a report written anywhere else fails the run even when every test passes.

`run_tests.py` runs every lint step even when an earlier one fails, so you see all failures at once. `--lint-only` and `--skip-lint` cannot be combined. To fix formatting rather than check it, run `uv run black src tests` and `uv run isort src tests`; for the pip package, run `uv run black --config pyproject.toml ../../packaging` and `uv run isort --settings-path pyproject.toml ../../packaging`. Keep the two apart: naming both in one call moves the tools' project root to the repository root, where the backend's configuration does not apply.

Run the frontend checks from `src/frontend`:

```bash
npm ci
npm run test:run
npm run lint                # CI adds --max-warnings <cap> from quality.yml
npm run build
npx vitest run --coverage   # coverage report in coverage/
```

To reproduce the `pip-package` job, run `python src/package_pip.py --skip-frontend` from the repository root; it needs `uv`, Python 3.11 and an existing `src/frontend_static`.

To reproduce the supply-chain checks, run `uv lock --check` in `src/backend` and `npm audit --audit-level=high` in `src/frontend`.

## Ratchets

A ratchet freezes existing debt so it can shrink but never grow. Each one records today's count in a baseline and fails when a count goes **up** (or a new file or function appears over the limit). Most also fail when a count goes **down** until you lower the baseline, so a gain cannot be quietly given back later. The backend ratchets are tests in `src/backend/tests/unit/architecture/` and run in both `backend-lint` and `backend-tests`.

| Ratchet | What it counts | Baseline |
|---|---|---|
| File size (`test_size_ratchet.py`) | `.py` files under `src/backend/src` and `.ts`/`.tsx` files under `src/frontend/src` over 800 lines. A new file may not pass 800, a baselined one may not pass 1500, and one already over 1500 may not grow | `file_size_baseline.json` |
| Function size (`test_size_ratchet.py`) | Python functions and methods in `src/backend/src` over 200 lines, keyed `path::Qualified.name`. Renaming or moving a long function counts as a new one | `function_size_baseline.json` |
| Ruff (`test_ruff_ratchet.py`) | Per-file hits of `BLE001`, `S110`, `TRY400`, `G004` and `B904` in `src/backend/src`, which are not in the ruff gate itself. A deliberate exception takes `# noqa: <code> — <reason>` | `ruff_ratchet_baseline.json` |
| Environment reads (`test_env_reads_stay_in_config.py`) | `os.getenv`/`os.environ` reads outside `config/settings.py`, `config/logging.py` and `utils/databricks_app.py`, keyed `path::VARIABLE`; retired settings may not be read at all. See the [configuration reference](./CONFIGURATION.md#settings-that-moved-from-environment-variables-to-the-ui) | `env_read_baseline.json` |
| Exception text in HTTP errors (`test_no_exception_text_in_http_errors.py`) | Routers that put an exception's text into an `HTTPException` detail | `http_exception_text_baseline.json` |

When a ratchet test says a count went down, lock the gain in from `src/backend`:

```bash
uv run python tests/unit/architecture/test_size_ratchet.py --update
uv run python tests/unit/architecture/test_ruff_ratchet.py --update
uv run python tests/unit/architecture/test_env_reads_stay_in_config.py --update
uv run python tests/unit/architecture/test_no_exception_text_in_http_errors.py --update
```

`--update` only lowers a baseline: it keeps the smaller of the recorded and current counts and drops keys that reached zero (`_ratchet.py`). It never records a new key or a higher count, so it cannot absorb a regression; when a count grows, fix the code. Commit the changed JSON with the change that earned it.

Three more checks work the same way without a JSON file:

- **import-linter** (`[tool.importlinter]` in `src/backend/pyproject.toml`, run by `lint-imports`). Each contract's `ignore_imports` list is a shrink-only baseline of known violations. import-linter errors on an ignore that no longer matches, so fixing an import means deleting its line; never add one.
- **mypy** (`check_types.py`). New diagnostics fail against `src/backend/mypy-baseline.json`.
- **ESLint warnings** (the `frontend` job). `--max-warnings` in `quality.yml` holds the warning count; lower it when you fix warnings, never raise it.

## Report-only checks and their follow-ups

These checks run but cannot fail a pull request yet. Each workflow file records its own follow-up:

- **Frontend coverage**: set the per-path floors in `vitest.config.ts` from the first report, remove `VITEST_COVERAGE_REPORT_ONLY`, then drop `continue-on-error`.
- **`alembic upgrade head` from empty**: the migration history has several roots and no baseline revision, so it cannot build a database from nothing. Add a baseline (or squash), then make the step gate and add `alembic check`.
- **Full-history secret scan**: triage the historical hits, rotate anything real, record the rest in a `.gitleaksignore`, then let the weekly scan gate.

## Releasing a version

Kasal has one version number, `VERSION` in `src/backend/src/config/settings.py`. The app reports it as the version on every Databricks User-Agent and in the OpenAPI document. Keep it plain `X.Y.Z`: the Databricks SDK rejects anything else when it builds the User-Agent, and the app would fail to start.

To release:

1. Set the new number in `settings.VERSION`, in both `pyproject.toml` files (the repository root and `src/backend`), and in `src/frontend/package.json` and `package-lock.json`. Then run `uv lock` in `src/backend`. `tests/unit/config/test_version.py` fails while any of them disagree.
2. Merge, then tag the release commit `v<version>`.
3. Run `.github/scripts/create_marketplace_tag.sh <version> <branch>` for the Marketplace tag. It refuses a number that differs from `settings.VERSION` on that branch.
4. To publish the pip package of that version, build and upload the wheel as described under [build and publish](./PIP_PACKAGE.md#build-and-publish). The wheel takes its version from the root `pyproject.toml`.

## See also

- [Developer guide](./DEVELOPER_GUIDE.md)
- [Validation and security](./VALIDATION_AND_SECURITY.md)
- [Supply chain security](./README_SECURITY_SUPPLY_CHAIN.md)
- [Configuration reference](./CONFIGURATION.md)

Back to the [documentation hub](./README.md).
