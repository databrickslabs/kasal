"""Unit-test isolation for process-wide state the root conftest does not cover."""

import sys

import pytest

from src.services.settings.auth_store import register_service_auth_store

# Every unit-test process registers the production auth store, so existing tests keep
# production behaviour. Fail-closed tests take the `no_auth_store` fixture instead.
register_service_auth_store()

_EXECUTOR = "src.services.execution.runtime.executor"
_HOOK_LISTS = ("_TOOL_PRE_HOOKS", "_TOOL_POST_HOOKS")


def _hook_lists():
    module = sys.modules.get(_EXECUTOR)
    found = [getattr(module, name, None) for name in _HOOK_LISTS]
    return [hooks if isinstance(hooks, list) else None for hooks in found]


@pytest.fixture(autouse=True)
def restore_tool_hook_lists():
    """Put the process-wide tool pre/post hook lists back after each test.

    The run subprocess entry points (``run_flow_in_process``,
    ``run_crew_in_process``) install the run's approval hook and, like a real
    subprocess that then exits, never remove it. Tests drive them in-process, so
    without this their hooks gated every later tool call on the same xdist
    worker: a test that checks which hooks fire saw 21 strangers.

    Reads the module from ``sys.modules`` rather than importing it, so test
    files that stub modules at import time are not handed a real executor.
    """
    saved = [list(hooks) if hooks is not None else [] for hooks in _hook_lists()]
    yield
    for hooks, before in zip(_hook_lists(), saved):
        if hooks is not None:
            hooks[:] = before


_RUN_SHUTDOWN = "src.services.execution.run_shutdown"


@pytest.fixture(autouse=True)
def restore_shutdown_flag():
    """Put the process-wide "app is stopping" flag back after each test.

    Driving the real lifespan to its end calls ``begin_shutdown()``, which in a
    real process is final. Tests do it in-process, so without this every later
    ``start_background`` on the same xdist worker dropped its work: the recipe
    mining tests failed or passed depending on which worker they landed on.

    Reads the module from ``sys.modules`` for the same reason as the hook lists.
    """
    module = sys.modules.get(_RUN_SHUTDOWN)
    before = getattr(module, "_closing", False) if module is not None else False
    yield
    module = sys.modules.get(_RUN_SHUTDOWN)
    if module is not None and isinstance(getattr(module, "_closing", None), bool):
        module._closing = before


_OTEL_CONFIG = "src.services.otel_tracing.otel_config"


@pytest.fixture(autouse=True)
def shut_down_run_tracer_providers():
    """Shut down the tracer provider a test's in-process run left running.

    A run's pipeline (``install_run_tracer_provider``) is a TracerProvider whose
    batched DB exporter writes from its own thread, and it becomes the
    process-global provider. Only the run's ``shutdown_provider()`` stops it, and
    the executor tests that drive a run in-process patch that out. The provider
    then outlived the test for the rest of the xdist worker: every later test's
    spans were written to the shared SQLite connection from that thread, under
    the first run's job id, in the middle of whatever the later test was doing.

    Reads the module from ``sys.modules`` for the same reason as the hook lists.
    """
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider

    before = trace.get_tracer_provider()
    yield
    left = [trace.get_tracer_provider()]
    module = sys.modules.get(_OTEL_CONFIG)
    if module is not None and hasattr(module, "_active_provider"):
        left.append(module._active_provider)
        module._active_provider = None
    for provider in {id(p): p for p in left if p is not before}.values():
        if isinstance(provider, TracerProvider):
            provider.shutdown()


#: The real ``EncryptionUtils.get_key_directory``, while the session swaps it.
_REAL_KEY_DIRECTORY = {}


@pytest.fixture(scope="session", autouse=True)
def isolated_encryption_keys(tmp_path_factory):
    """Point EncryptionUtils at a key pair under the session's temp directory.

    Every save of a tool-config column encrypts, so without this a unit test
    would read, or create, the key files in the real HOME. Tests that need a
    pair of their own patch ``get_key_directory`` themselves; the tests of
    ``get_key_directory`` itself use ``real_key_directory``.
    """
    from src.utils.encryption_utils import EncryptionUtils

    key_dir = tmp_path_factory.mktemp("encryption-keys")
    original = EncryptionUtils.__dict__["get_key_directory"]
    _REAL_KEY_DIRECTORY["function"] = original
    EncryptionUtils.get_key_directory = staticmethod(lambda: key_dir)
    try:
        yield key_dir
    finally:
        EncryptionUtils.get_key_directory = original


@pytest.fixture
def real_key_directory(monkeypatch):
    """Undo the isolation, for a test of ``get_key_directory`` itself."""
    from src.utils.encryption_utils import EncryptionUtils

    monkeypatch.setattr(
        EncryptionUtils, "get_key_directory", _REAL_KEY_DIRECTORY["function"]
    )


@pytest.fixture(autouse=True)
def forget_decrypted_values():
    """Never serve one test a plaintext another test decrypted (or mocked)."""
    module = sys.modules.get("src.utils.sensitive_data_utils")
    forget = getattr(module, "forget_decrypted_values", None)
    if forget is not None:
        forget()
    yield


@pytest.fixture
def no_auth_store():
    """No auth store registered for the test; the prior registration is restored after."""
    from src.utils.auth_store import (
        clear_auth_store,
        register_auth_store,
        registered_auth_store,
    )

    previous = registered_auth_store()
    clear_auth_store()
    yield
    if previous is not None:
        register_auth_store(previous)
