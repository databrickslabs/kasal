"""
Global test configuration for pytest.

This file is automatically loaded by pytest and contains global fixtures
and configuration settings that apply to all tests.
"""

import asyncio
import os
import sys
import warnings
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

# Point the process at a throwaway database BEFORE anything imports settings.
#
# This cannot be a fixture. `config/settings.py` evaluates
# `os.getenv("DATABASE_TYPE", ...)` and `os.getenv("SQLITE_DB_PATH", ...)` when
# the Settings CLASS BODY runs — i.e. at import, during collection — so an
# autouse `monkeypatch.setenv` further down this file always loses the race.
#
# These are HARD-SET, not `setdefault`. The default path is the absolute
# BACKEND_ROOT/app.db — the real development database — so a shell that
# exported SQLITE_DB_PATH=app.db (or DATABASE_TYPE=postgres) used to send the
# import-time `settings`, and with it the session factory, straight at the dev
# database; the pollution guard at the bottom of this file only notices NEW
# files, so writes into an existing app.db passed silently. "sqlite" is also
# the Settings default, so pinning it bakes nothing unusual into the class.
# DATABASE_URI / SYNC_DATABASE_URI are dropped because BaseSettings would read
# an exported one verbatim and bypass both of the above. Tests that need other
# values construct Settings(...) or patch os.environ themselves.
os.environ["DATABASE_TYPE"] = "sqlite"
os.environ["SQLITE_DB_PATH"] = ":memory:"
os.environ.pop("DATABASE_URI", None)
os.environ.pop("SYNC_DATABASE_URI", None)

# Everything a test run writes goes in ONE place: tests/.artifacts/. It is
# git-ignored, safe to delete, and the pollution guard at the bottom of this
# file asserts nothing lands outside it.
#
# LOG_DIR must be set here for the same import-time reason as the DB path:
# services/llm/manager.py resolves its log file at module import, so a fixture
# would be too late. Without this the suite writes 35 log files into
# backend/logs/, the same directory the dev server uses.
# Hard-set: with setdefault, an exported LOG_DIR sent test lines into the real
# logs/llm.log, which the guard misses (it only notices NEW files).
_ARTIFACTS = os.path.join(os.path.dirname(__file__), ".artifacts")
os.environ["LOG_DIR"] = os.path.join(_ARTIFACTS, "logs")
os.environ["KASAL_MEMORY_DIR"] = os.path.join(_ARTIFACTS, "memory")
# Real spans (the chat dispatcher's) otherwise create ./mlflow.db + ./mlruns in
# the CWD. file:, not sqlite:, which still puts trace artifacts in ./mlruns.
os.environ["MLFLOW_TRACKING_URI"] = "file://" + os.path.join(_ARTIFACTS, "mlruns")
# Do not load a developer's CLI credentials during a unit test. Tests requiring
# SDK authentication supply credentials or patch the SDK explicitly.
os.environ["DATABRICKS_CONFIG_FILE"] = os.devnull

# Import numpy (and its lazy submodules) to completion BEFORE pytest collection
# imports any test module. During collection, a half-finished numpy import
# (KeyError('numpy.exceptions') / "partially initialized module 'numpy'")
# makes chromadb imports fail (the engine memory vector store); the failed import
# evicts modules from sys.modules, and later imports get FRESH classes —
# silently disconnecting the gpt-oss monkey patches the suite asserts on.
try:
    import numpy
    import numpy.exceptions  # noqa: F401
except Exception:
    pass

# Register every ORM model up front. A `patch.dict("sys.modules", ...)` drops
# modules first imported inside it; if that was a model, the re-import fails
# with "Table '...' is already defined" unless an earlier file imported it.
import src.models.all_models  # noqa: E402

# Build the LLM handler classes from the REAL transport LLM before any test can
# patch it. `class VLLMFunctionCallingLLM(LLM)` evaluated while a test has
# `src.core.llm.transport.LLM` patched becomes a MagicMock, stays cached, and
# fails every later test in that xdist worker that imports the LLM manager
# (`Forward reference must be an expression`): an order-dependent failure that
# only shows up with some file-to-worker assignments.
import src.services.llm.handlers  # noqa: E402,F401

# Suppress noisy third-party warnings early (before module imports trigger them).
# These come from pyspark (distutils), starlette (python_multipart), and mlflow
# (type hints) and are not actionable — they originate in vendored dependencies.
warnings.filterwarnings("ignore", category=DeprecationWarning, module=r"pyspark\..*")
warnings.filterwarnings("ignore", category=DeprecationWarning, module=r"distutils\..*")
warnings.filterwarnings("ignore", category=DeprecationWarning, module=r"pydantic\..*")
warnings.filterwarnings(
    "ignore", category=PendingDeprecationWarning, module=r"starlette\..*"
)
warnings.filterwarnings(
    "ignore", category=PendingDeprecationWarning, module=r"multipart\..*"
)
warnings.filterwarnings(
    "ignore", message=r".*type hints.*predict.*", category=UserWarning
)
warnings.filterwarnings(
    "ignore", category=RuntimeWarning, module=r"multiprocessing\..*"
)
warnings.filterwarnings("ignore", category=RuntimeWarning, module=r"asyncio\..*")

# Add the backend directory to the Python path so that 'src' can be imported
backend_dir = os.path.abspath(os.path.dirname(os.path.dirname(__file__)))
if backend_dir not in sys.path:
    sys.path.insert(0, backend_dir)


# Configure asyncio for pytest
@pytest.fixture(scope="session")
def event_loop():
    """Create an instance of the default event loop for the test session."""
    policy = asyncio.get_event_loop_policy()
    loop = policy.new_event_loop()
    yield loop
    loop.close()


# Global test database configuration
@pytest.fixture
def test_db_config():
    """Test database configuration."""
    return {
        "DATABASE_URI": "sqlite+aiosqlite:///:memory:",
        "DATABASE_TYPE": "sqlite",
        "SQLITE_DB_PATH": ":memory:",
    }


# Mock logger for testing
@pytest.fixture
def mock_logger():
    """Create a mock logger for testing."""
    logger = MagicMock()
    logger.info = MagicMock()
    logger.error = MagicMock()
    logger.warning = MagicMock()
    logger.debug = MagicMock()
    return logger


# Mock datetime for consistent testing
@pytest.fixture
def fixed_datetime():
    """Return a fixed datetime for consistent testing."""
    return datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)


# Common test data fixtures
@pytest.fixture
def sample_uuid():
    """Return a sample UUID string for testing."""
    return "12345678-1234-5678-9012-123456789012"


@pytest.fixture
def sample_execution_data():
    """Sample execution data for testing."""
    return {
        "job_id": "test-job-123",
        "status": "pending",
        "run_name": "Test Execution",
        "inputs": {"key": "value"},
        "planning": True,
        "created_at": datetime.now(UTC),
    }


@pytest.fixture
def sample_crew_data():
    """Sample crew data for testing."""
    return {
        "name": "Test Crew",
        "description": "A test crew",
        "agents_yaml": {"agent1": {"role": "researcher"}},
        "tasks_yaml": {"task1": {"description": "research task"}},
    }


@pytest.fixture
def sample_flow_data():
    """Sample flow data for testing."""
    return {
        "name": "Test Flow",
        "description": "A test flow",
        "nodes": [{"id": "node1", "type": "agent"}],
        "edges": [{"source": "node1", "target": "node2"}],
        "flow_config": {"setting": "value"},
    }


# Async mock helpers
@pytest.fixture
def async_mock():
    """Create an AsyncMock for testing async functions."""
    return AsyncMock()


@pytest.fixture
def mock_async_session():
    """Create a mock async database session."""
    session = AsyncMock()
    session.add = MagicMock()
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.close = AsyncMock()
    session.execute = AsyncMock()
    return session


# Test environment setup
@pytest.fixture(autouse=True)
def setup_test_env(monkeypatch):
    """Setup test environment variables."""
    monkeypatch.setenv("DATABASE_TYPE", "sqlite")
    monkeypatch.setenv("SQLITE_DB_PATH", ":memory:")
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("DEBUG_MODE", "true")


_ISOLATED_ENV_PREFIXES = ("DATABRICKS_", "MLFLOW_")


@pytest.fixture(autouse=True)
def isolate_databricks_and_mlflow_env():
    """Restore every DATABRICKS_* / MLFLOW_* variable after each test.

    Several code paths (MLflow setup, URL normalisation, the subprocess helpers)
    write a workspace host or token into os.environ, and some tests drive them
    without monkeypatch. A host left behind makes a later test's real MLflow /
    databricks-sdk call retry against it for minutes instead of failing at once,
    which under xdist hung whole workers. Every test starts from the same env.
    """
    before = {
        k: v for k, v in os.environ.items() if k.startswith(_ISOLATED_ENV_PREFIXES)
    }
    yield
    for key in [k for k in os.environ if k.startswith(_ISOLATED_ENV_PREFIXES)]:
        if key not in before:
            del os.environ[key]
    for key, value in before.items():
        if os.environ.get(key) != value:
            os.environ[key] = value


@pytest.fixture(autouse=True)
def restore_multiprocessing_contexts():
    """Undo attribute patches on the process-wide multiprocessing contexts.

    The executors keep ``self._ctx = multiprocessing.get_context("spawn")``, a
    singleton, and many executor tests do ``executor._ctx.Queue = MagicMock(...)``.
    That replaces ``Queue`` on the shared context for every later test in the
    worker, so a test that spawns a real child (test_run_wait) got a MagicMock
    queue whenever such a file ran before it on the same xdist worker.
    """
    import multiprocessing

    contexts = [multiprocessing.get_context(m) for m in ("spawn", "fork")]
    saved = [dict(vars(ctx)) for ctx in contexts]
    yield
    for ctx, before in zip(contexts, saved):
        current = vars(ctx)
        for name in [n for n in current if n not in before]:
            delattr(ctx, name)
        for name, value in before.items():
            if current.get(name) is not value:
                setattr(ctx, name, value)


@pytest.fixture(autouse=True)
def restore_engine_settings_snapshot():
    """Restore the process-wide Configuration → Engines snapshot after each test.

    Engine-config writes (and a lifespan startup) update it, so without this a
    test that saved a budget override changed the budgets of every later test
    on the same xdist worker.
    """
    from src.services.settings import engine_settings

    saved = dict(engine_settings._snapshot)
    yield
    engine_settings._snapshot.clear()
    engine_settings._snapshot.update(saved)


@pytest.fixture
def engine_setting(monkeypatch):
    """Set a Configuration → Engines setting for one test: ``engine_setting(key, v)``."""
    from src.services.settings import engine_settings

    def _set(key, value):
        monkeypatch.setitem(
            engine_settings._snapshot,
            key,
            str(value).lower() if isinstance(value, bool) else str(value),
        )

    return _set


@pytest.fixture(autouse=True)
def no_leaked_databricks_auth_window(request):
    """Fail a test that leaves a Databricks credential scope (sp_auth) open.

    A scope is context-local, so a leak cannot reach another request — but in
    the test runner's main thread it would authenticate every later test's
    MLflow/SDK client as the leaked identity. Reset it so the rest of the suite
    is unaffected.
    """
    yield
    sp_auth = sys.modules.get("src.services.mlflow.sp_auth")
    if sp_auth is None or sp_auth.current_credentials() is None:
        return
    sp_auth._CREDENTIALS.set(None)
    pytest.fail(
        f"{request.node.nodeid} left a Databricks credential scope open "
        "(sp_auth); close it, e.g. via _restore_environment_vars",
        pytrace=False,
    )


# Cleanup fixtures
@pytest.fixture(autouse=True)
def cleanup_after_test():
    """Cleanup after each test.

    Snapshot every existing logger's handler list before the test and restore
    it afterwards. Without this, a test that attaches a unittest.mock handler to
    a real logger (root or any `src.*` logger) and forgets to remove it poisons
    the whole suite: Python's logging.callHandlers does
    ``record.levelno >= hdlr.level`` and a Mock's ``.level`` is not comparable to
    an int, so EVERY later test that emits a log record up that hierarchy dies
    with ``TypeError: '>=' not supported between instances of 'int' and
    'MagicMock'``. Restoring handler lists keeps such leaks contained to the
    test that caused them.

    Also reset the run-subprocess role: the process_crew/flow executor entry
    points mark this process as a run subprocess (``core.process_role``) in-process
    (intended for the spawned interpreter), so any test that exercises them
    leaks the flag and silently flips subprocess-mode branches (e.g. the trace
    repository's parent-existence check, SSE-broadcast gates) for every test
    that runs after it.
    """
    import logging

    saved = {logging.getLogger(): logging.getLogger().handlers[:]}
    for name in list(logging.root.manager.loggerDict):
        lg = logging.getLogger(name)
        if isinstance(lg, logging.Logger):
            saved[lg] = lg.handlers[:]
    try:
        yield
    finally:
        for lg, handlers in saved.items():
            lg.handlers[:] = handlers
        # Child entry points driven in-process set the run-subprocess role and prime
        # the run credential; neither may leak (a primed one answers group-less auth).
        from src.core import process_role
        from src.utils import run_credential

        process_role.reset()
        run_credential.reset_run_credential()
        # The resolved-template cache is module-global; without clearing it a
        # template one test resolved bleeds into the next test's expectations.
        # (Sync fixture → clear the dict directly; no event loop is running.)
        try:
            from src.core.cache import template_cache

            template_cache._cache.clear()
        except Exception:
            pass


# Files pytest must not collect.
#
# This matches by BASENAME, not path — an entry here silently skips EVERY file
# with that name anywhere in the tree. That trap cost real coverage twice: one
# entry was skipping a working 22-test suite that merely shared a name with a
# broken one, and a new tests/.../test_context.py was never collected because an
# unrelated entry claimed the name. Add a path-specific guard instead if you can.
#
# The list used to hold 32 entries. 24 of them were auto-generated test
# templates (`pass` bodies, imports of symbols that never existed) — deleted,
# along with the tests for removed features (dspy_*, gpt5_llm_wrapper,
# mlflow_scope_error_handler). Six imported fine and now run. Two pointed at
# files that no longer existed.
_BROKEN_IMPORT_FILES: set = set()

# Also skip converter test directories that have systemic import problems
# NOTE: "converters" was previously listed here due to stale import errors.
# Those have been fixed; converter tests now import real source classes and
# run with proper coverage.
_BROKEN_IMPORT_DIRS: set = set()


# Configure pytest to ignore certain files and patterns
def pytest_ignore_collect(collection_path, config):
    """Ignore router files and broken test modules during test collection."""
    path_str = str(collection_path)

    # Skip any files in the src/api directory when running tests
    if "src/api" in path_str and not path_str.endswith("_test.py"):
        return True

    # Skip directories with systemic import issues
    for broken_dir in _BROKEN_IMPORT_DIRS:
        if f"/unit/{broken_dir}" in path_str:
            return True

    # Skip individual test files with broken imports
    filename = os.path.basename(path_str)
    if filename in _BROKEN_IMPORT_FILES:
        return True

    return False


# Test collection modifiers
def pytest_collection_modifyitems(config, items):
    """Modify test collection to add markers and filter out non-test items."""
    # Temporarily disabled custom marking logic to resolve indentation issues
    return


# Guardrail test fixtures
@pytest.fixture
def mock_sync_session(monkeypatch):
    """Patch ``sync_session_factory`` in the demo guardrail modules.

    Returns the SESSION that ``with sync_session_factory() as session:`` yields,
    which is what a test wants to assert on — it is passed to
    ``DataProcessingRepository(sync_session=...)`` and is where ``commit()``
    lands.

    Replaces the old ``mock_uow`` fixture: the guardrails used to reach the
    session through the ``SyncUnitOfWork`` singleton, which no longer exists.
    ``raising=False`` is deliberate — a module that stops using the factory
    should not fail here, it should fail on its own assertions.
    """
    from unittest.mock import MagicMock

    session = MagicMock()
    factory = MagicMock()
    factory.return_value.__enter__.return_value = session
    factory.return_value.__exit__.return_value = False

    for module in (
        "empty_data_processing_guardrail",
        "data_processing_guardrail",
        "data_processing_count_guardrail",
    ):
        monkeypatch.setattr(
            f"src.services.guardrails.demo.{module}.sync_session_factory",
            factory,
            raising=False,
        )
    return session


@pytest.fixture
def mock_repo_class(monkeypatch):
    """Patch DataProcessingRepository in guardrail modules and return the mock class."""
    from unittest.mock import MagicMock

    mock_cls = MagicMock()
    # Patch in all guardrail modules that may reference DataProcessingRepository
    monkeypatch.setattr(
        "src.services.guardrails.demo.empty_data_processing_guardrail.DataProcessingRepository",
        mock_cls,
        raising=False,
    )
    monkeypatch.setattr(
        "src.services.guardrails.demo.data_processing_guardrail.DataProcessingRepository",
        mock_cls,
        raising=False,
    )
    monkeypatch.setattr(
        "src.services.guardrails.demo.data_processing_count_guardrail.DataProcessingRepository",
        mock_cls,
        raising=False,
    )
    return mock_cls


"""

            item.add_marker(pytest.mark.integration)
"""


# Ensure tests that reference mock_repo_class without requesting the fixture get a valid symbol
# and patch guardrail modules to use that mock repository.
def pytest_runtest_setup(item):
    try:
        from unittest.mock import MagicMock

        mod = getattr(item, "module", None)
        if mod is None:
            return
        if not hasattr(mod, "mock_repo_class"):
            mock_cls = MagicMock(name="DataProcessingRepository")
            # Provide a default repo instance; tests can override via mock_repo_class.return_value
            default_repo = MagicMock(name="DataProcessingRepositoryInstance")
            # Configure default behavior per-test: skip unless an exception test
            if "general_exception_handling" in getattr(
                item, "name", ""
            ) or "exception_traceback" in getattr(item, "name", ""):
                default_repo.count_total_records_sync.side_effect = Exception(
                    "General error"
                )
            mock_cls.return_value = default_repo

            # Also stub sync_session_factory so guardrails don't touch a real DB.
            # This replaces a SyncUnitOfWork stub: that class is gone, and leaving
            # the attribute injected here let `@patch(...SyncUnitOfWork)` in the
            # guardrail tests keep resolving against a name the source no longer
            # has — i.e. those tests passed without exercising anything.
            session_mock = MagicMock(name="SyncSession")
            factory_mock = MagicMock(name="sync_session_factory")
            factory_mock.return_value.__enter__.return_value = session_mock
            factory_mock.return_value.__exit__.return_value = False

            # Patch guardrail modules to use these mocks
            for module_name in (
                "data_processing_count_guardrail",
                "data_processing_guardrail",
                "empty_data_processing_guardrail",
            ):
                try:
                    import importlib

                    m = importlib.import_module(
                        f"src.services.guardrails.demo.{module_name}"
                    )
                    m.DataProcessingRepository = mock_cls
                    m.sync_session_factory = factory_mock
                except Exception:
                    pass

            # Expose mocks in module namespace for tests that reference them as bare names
            setattr(mod, "mock_repo_class", mock_cls)
            setattr(mod, "mock_sync_session", session_mock)
    except Exception:
        # Never block test collection on setup utilities
        pass


# ---------------------------------------------------------------------------
# Source-tree pollution guard
# ---------------------------------------------------------------------------
# A test run must not leave files in the source tree. This kept regressing
# because nothing detected it — the artifacts were all git-ignored, so they
# never showed up in a diff, and "ignored" is not the same as "not created".
#
# Two real bugs hid behind that: a CWD-relative "./app.db" default that created
# empty databases wherever a process happened to start (repo root, src/,
# src/frontend/), and a depth-counting log path that redirected LLM logs and the
# litellm cache into backend/src/logs the moment its module moved.

_POLLUTION_IGNORED = (
    ".artifacts",
    "__pycache__",
    ".pytest_cache",
    ".import_linter_cache",
    ".coverage",
    ".venv",
    "node_modules",
    ".git",
)


@pytest.fixture(autouse=True)
def _isolate_logging_config():
    """Restore global logging state around every test.

    ``caplog`` works by installing a handler on the ROOT logger, so it only sees
    a record if the emitting logger still propagates, its level still allows the
    record, and ``logging.disable()`` is not swallowing it. All three are
    process-global, and this codebase reconfigures them: LoggerManager builds
    domain loggers with their own handlers and turns propagation off.

    The result was caplog assertions that passed or failed on collection order —
    a test in tests/unit/services/otel_tracing failing because something in a
    file that ran before it, on the same xdist worker, had left a logger muted.

    Snapshot-and-restore, so config installed by a module- or session-scoped
    fixture survives, and only what a single test changes gets rolled back.
    Loggers created DURING the test are returned to a fresh logger's defaults.
    """
    import logging

    manager = logging.root.manager
    root = logging.getLogger()
    saved_disable = manager.disable
    saved_root = (root.level, root.handlers[:])
    saved = {
        name: (logger.level, logger.propagate, logger.handlers[:])
        for name, logger in list(manager.loggerDict.items())
        if isinstance(logger, logging.Logger)
    }
    try:
        yield
    finally:
        manager.disable = saved_disable
        root.setLevel(saved_root[0])
        root.handlers[:] = saved_root[1]
        for name, logger in list(manager.loggerDict.items()):
            if not isinstance(logger, logging.Logger):
                continue
            if name in saved:
                level, propagate, handlers = saved[name]
                logger.setLevel(level)
                logger.propagate = propagate
                logger.handlers[:] = handlers
            else:
                # Created during the test — back to what logging.getLogger()
                # hands out for a name nobody has configured.
                logger.setLevel(logging.NOTSET)
                logger.propagate = True
                logger.handlers[:] = []


@pytest.fixture(autouse=True)
def _isolate_logger_manager():
    """Restore the LoggerManager singleton. Tests that reset it, or point it at
    a since-deleted TemporaryDirectory, broke later tests in the worker."""
    from src.core.logger import LoggerManager as cls

    instance, initialized = cls._instance, cls._initialized
    state = dict(vars(instance)) if instance is not None else None
    yield
    cls._instance, cls._initialized = instance, initialized
    if instance is not None and state is not None:
        vars(instance).clear()
        vars(instance).update(state)


@pytest.fixture(autouse=True)
def _isolate_user_context():
    """Keep one test's group/user context out of every later test.

    UserContext keeps its state in module-level ContextVars. A SYNC test that
    reaches code calling ``UserContext.set_group_context`` sets them in the main
    context, where they persist for the rest of the worker's run. (Async tests
    are already safe — the event loop runs each coroutine in a copy of the
    context — which is why this only ever bit on some orderings.)

    The symptom was remote from the cause: a flow-builder test passes a local
    stub ``class GC`` with only ``group_ids``; three files later, guardrail tests
    failed because ``_apply_llm_guardrail`` did ``gc.primary_group_id`` on that
    stub, raised AttributeError, and had it swallowed by a broad ``except`` —
    so the guardrail was silently not applied and the assertion failed with no
    hint as to why.
    """
    import sys

    module = sys.modules.get("src.utils.user_context")
    if module is None:
        yield
        return

    saved = []
    for name in ("_group_context", "_user_context", "_user_access_token"):
        var = getattr(module, name, None)
        if var is not None:
            saved.append((var, var.get()))
    try:
        yield
    finally:
        for var, value in saved:
            var.set(value)


@pytest.fixture(autouse=True)
def _isolate_execution_registry():
    """Stop one test's in-flight executions leaking into every later test.

    ``ExecutionService.executions`` is a CLASS-level dict — process-global, and
    shared by every test that runs in the same xdist worker. ``list_executions``
    merges it with the DB rows, so a test that creates an execution makes later
    tests see it: test_list_executions_minimal_db hands the router a fake session
    returning zero rows, then failed with a pydantic ValidationError for
    ``group_id=123`` — an int belonging to some other test's fixture, from a run
    that had nothing to do with it.

    Snapshot-and-restore rather than clear-after: a test still sees whatever a
    module- or session-scoped fixture put there, but nothing it adds escapes.
    Looked up through sys.modules so an unrelated test run never has to import
    the execution service just to tear it down.
    """
    import sys

    module = sys.modules.get("src.services.execution.service")
    registry = getattr(getattr(module, "ExecutionService", None), "executions", None)
    if registry is None:
        yield
        return

    before = dict(registry)
    try:
        yield
    finally:
        registry.clear()
        registry.update(before)


@pytest.fixture(autouse=True)
def _isolate_pending_execution_outcomes():
    yield
    module = sys.modules.get("src.services.execution.finalization")
    if module is not None:
        module._pending.clear()


def _tree_snapshot(root):
    """Every file under root, minus the directories tests are allowed to write."""
    import pathlib

    found = set()
    for path in pathlib.Path(root).rglob("*"):
        rel = path.relative_to(root).as_posix()
        if any(part in rel for part in _POLLUTION_IGNORED):
            continue
        if path.is_file():
            found.add(rel)
    return found


_pollution_snapshot: set = set()


def pytest_configure(config):
    """Snapshot the tree once, on the controller, before anything runs."""
    global _pollution_snapshot
    if hasattr(config, "workerinput"):
        return  # an xdist worker; the controller owns this check
    if os.environ.get("KASAL_ALLOW_TEST_ARTIFACTS") == "1":
        return
    # Imported lazily, and NOT depth-counted from __file__: a conftest that
    # computes the backend root as parent.parent breaks silently the day the
    # file moves, which is the same bug class this guard exists to catch.
    from src.utils.paths import BACKEND_ROOT

    _pollution_snapshot = _tree_snapshot(BACKEND_ROOT)


@pytest.hookimpl(tryfirst=True)
def pytest_sessionfinish(session, exitstatus):
    """Fail the run if it wrote anything outside tests/.artifacts/.

    A hook rather than a fixture, and only on the controller. As a
    session-scoped fixture this ran once PER XDIST WORKER, so each worker saw
    every other worker's log writes as new files and failed — intermittently,
    and attributed to whichever test happened to be last. A guard that cries
    wolf gets deleted, so it runs exactly once, where it can see the whole run.
    """
    if hasattr(session.config, "workerinput"):
        return
    if os.environ.get("KASAL_ALLOW_TEST_ARTIFACTS") == "1":
        return
    if not _pollution_snapshot:
        return

    from src.utils.paths import BACKEND_ROOT

    created = sorted(_tree_snapshot(BACKEND_ROOT) - _pollution_snapshot)
    if created:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
        reporter = session.config.pluginmanager.getplugin("terminalreporter")
        message = (
            "the test run created files outside tests/.artifacts/:\n  "
            + "\n  ".join(created)
            + "\n\nPoint whatever wrote them at tests/.artifacts (see the env vars "
            "at the top of tests/conftest.py), or use tmp_path."
            # This warning names a PATH, and some of those paths are also where
            # the development server keeps live data — app.db above all. Say so:
            # the obvious response to "a file appeared" is to delete it, and
            # doing that to app.db destroys the dev database. (It happened. The
            # file survived only because a lingering subprocess still held the
            # unlinked inode open.) Inspect before removing; a stray file from a
            # test run is empty, and the real one is not.
            + "\n\nDo NOT blind-delete these. `app.db` is the DEV DATABASE when "
            "the server has been run locally — check the size and table count "
            "before removing anything (an empty stray is ~4KB with 0 tables)."
        )
        if reporter is not None:
            reporter.write_line(message, red=True)
        else:
            print(message, file=sys.stderr)


@pytest.fixture
def kasal_harness():
    """Opt in when a test constructs Kasal runtime objects directly."""
    from src.services.execution.harnesses import bind

    with bind("kasal"):
        yield
