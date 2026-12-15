"""Databricks Sandbox sessions: the ONE place Kasal calls ``w.sandbox``.

Databricks Sandbox (Beta) is isolated, serverless Linux compute for code an
agent writes: Python, Node.js and the Databricks CLI, with ``/Workspace`` and
``/Volumes`` mounted. Each sandbox gets its own Databricks credential, for the
identity that created it. Started with a user's on-behalf-of token it can read
and write exactly what that user can (Unity Catalog permissions apply), so the
caller decides the identity, never this module.

A session owns at most one sandbox. It starts on first use, serves every call
of one run (installed packages and files under ``/tmp`` persist between calls;
Python variables do not, each call is a new process), and is deleted when the
session is closed, garbage collected, or the process exits. The inactivity
timeout set at creation is the backstop for a process that is killed.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
import weakref
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from databricks.sdk.errors import DatabricksError, NotFound
from databricks.sdk.service.sandbox import (
    ComputeSpec,
    Duration,
    Sandbox,
    SandboxAPI,
    SandboxSpec,
)

logger = logging.getLogger(__name__)

PENDING = "SANDBOX_STATE_PENDING"
RUNNING = "SANDBOX_STATE_RUNNING"

#: Every sandbox Kasal starts is named ``kasal-<12 hex>``, so a leaked one is
#: recognisable in ``databricks sandbox list``.
NAME_PREFIX = "kasal-"

_STATUSES = {
    "EXECUTE_COMMAND_STATUS_COMPLETED": "completed",
    "EXECUTE_COMMAND_STATUS_FAILED": "failed",
    "EXECUTE_COMMAND_STATUS_TIMED_OUT": "timed_out",
}


class SandboxError(RuntimeError):
    """The sandbox could not be started or used. The message says why."""


@dataclass(frozen=True)
class CommandResult:
    """What one command in the sandbox produced."""

    status: str  # "completed", "failed", "timed_out", or the API's own value
    exit_code: Optional[int]
    stdout: str
    stderr: str
    #: stdout and stderr are each capped by the service (512 KiB).
    truncated: bool


def _duration(seconds: int) -> Duration:
    return Duration(seconds=int(seconds))


def _state(sandbox: Sandbox) -> Optional[str]:
    status = sandbox.status
    return status.state.value if status and status.state else None


def _delete(api: SandboxAPI, name: str) -> None:
    """Delete ``name``; an already deleted sandbox is fine.

    Runs from a finalizer, so it must not raise: a sandbox left behind stops at
    its inactivity timeout.
    """
    try:
        api.delete_sandbox(name=name)
    except NotFound:
        return
    except DatabricksError as error:
        logger.warning("Could not delete sandbox %s: %s", name, error)
        return
    logger.info("Deleted sandbox %s", name)


class SandboxSession:
    """One sandbox, started lazily and deleted on close."""

    def __init__(
        self,
        api: SandboxAPI,
        *,
        display_name: str = "Kasal",
        inactivity_timeout_seconds: int = 900,
        start_timeout_seconds: int = 300,
        poll_seconds: float = 2.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._api = api
        self._display_name = display_name
        self._inactivity_timeout = inactivity_timeout_seconds
        self._start_timeout = start_timeout_seconds
        self._poll = poll_seconds
        self._sleep = sleep
        self._clock = clock
        self._name: Optional[str] = None
        self._finalizer: Optional[weakref.finalize] = None
        self._lock = threading.Lock()

    @property
    def name(self) -> Optional[str]:
        """``sandboxes/<id>`` once started, else None."""
        return self._name

    def start(self) -> str:
        """Start the sandbox if it is not running yet; return its name."""
        with self._lock:
            if self._name:
                return self._name
            sandbox_id = f"{NAME_PREFIX}{uuid.uuid4().hex[:12]}"
            spec = SandboxSpec(
                compute=ComputeSpec(
                    inactivity_timeout=_duration(self._inactivity_timeout)
                )
            )
            created = self._api.create_sandbox(
                sandbox=Sandbox(display_name=self._display_name, spec=spec),
                sandbox_id=sandbox_id,
            )
            name = created.name or f"sandboxes/{sandbox_id}"
            # Registered before waiting, so a sandbox that never comes up is
            # still deleted: on failure below, at garbage collection, at exit.
            finalizer = weakref.finalize(self, _delete, self._api, name)
            started = False
            try:
                self._wait_until_running(name, _state(created))
                started = True
            finally:
                if not started:
                    finalizer()
            self._finalizer = finalizer
            self._name = name
            logger.info("Started sandbox %s", name)
            return name

    def _wait_until_running(self, name: str, state: Optional[str]) -> None:
        deadline = self._clock() + self._start_timeout
        while state in (None, PENDING):
            if self._clock() >= deadline:
                raise SandboxError(
                    f"Sandbox {name} did not start within {self._start_timeout}s"
                )
            self._sleep(self._poll)
            state = _state(self._api.get_sandbox(name=name))
        if state != RUNNING:
            raise SandboxError(f"Sandbox {name} is {state}, not running")

    def run(
        self,
        cmd: str,
        args: List[str],
        *,
        envs: Optional[Dict[str, str]] = None,
        timeout_seconds: int = 120,
    ) -> CommandResult:
        """Run ``cmd args`` (no shell) and wait for it to exit."""
        name = self.start()
        response = self._api.execute_command_sync(
            name=name,
            cmd=cmd,
            args=args,
            envs=envs,
            execution_timeout=_duration(timeout_seconds),
        )
        raw = response.status.value if response.status else "unknown"
        return CommandResult(
            status=_STATUSES.get(raw, raw),
            exit_code=response.exit_code,
            stdout=response.stdout or "",
            stderr=response.stderr or "",
            truncated=bool(response.truncated),
        )

    def close(self) -> None:
        """Delete the sandbox now (idempotent)."""
        with self._lock:
            finalizer, self._finalizer, self._name = self._finalizer, None, None
        if finalizer is not None:
            finalizer()

    def __enter__(self) -> "SandboxSession":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()
