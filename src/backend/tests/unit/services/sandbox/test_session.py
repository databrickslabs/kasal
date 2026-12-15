"""SandboxSession: one sandbox per session, always deleted."""

import gc
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound
from databricks.sdk.service.sandbox import (
    ExecuteCommandStatus,
    ExecuteCommandSyncResponse,
    Sandbox,
    SandboxState,
    SandboxStatus,
)

from src.services.sandbox.session import NAME_PREFIX, SandboxError, SandboxSession


def _sandbox(name, state):
    return Sandbox(name=name, status=SandboxStatus(state=state) if state else None)


class FakeSandboxAPI:
    """The four calls a session makes, recorded."""

    def __init__(
        self, states=(SandboxState.SANDBOX_STATE_RUNNING,), delete_raises=None
    ):
        self.states = list(states)
        self.delete_raises = delete_raises
        self.created, self.deleted, self.commands = [], [], []

    def create_sandbox(self, sandbox, sandbox_id):
        self.created.append((sandbox, sandbox_id))
        return _sandbox(f"sandboxes/{sandbox_id}", SandboxState.SANDBOX_STATE_PENDING)

    def get_sandbox(self, name):
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return _sandbox(name, state)

    def execute_command_sync(
        self, name, cmd, args=None, envs=None, execution_timeout=None
    ):
        self.commands.append(
            SimpleNamespace(
                name=name,
                cmd=cmd,
                args=args,
                envs=envs,
                timeout=execution_timeout.seconds,
            )
        )
        return ExecuteCommandSyncResponse(
            status=ExecuteCommandStatus.EXECUTE_COMMAND_STATUS_COMPLETED,
            exit_code=0,
            stdout="hello\n",
            stderr="",
            truncated=False,
        )

    def delete_sandbox(self, name):
        self.deleted.append(name)
        if self.delete_raises:
            raise self.delete_raises


def _session(api, **kwargs):
    return SandboxSession(api, sleep=lambda _s: None, **kwargs)


def test_the_sandbox_starts_once_and_serves_every_call():
    api = FakeSandboxAPI(
        states=[SandboxState.SANDBOX_STATE_PENDING, SandboxState.SANDBOX_STATE_RUNNING]
    )
    session = _session(api, inactivity_timeout_seconds=600)

    first = session.run("python3", ["-c", "print(1)"], timeout_seconds=30)
    session.run("python3", ["-c", "print(2)"])

    assert len(api.created) == 1
    sandbox, sandbox_id = api.created[0]
    assert sandbox_id.startswith(NAME_PREFIX)
    assert sandbox.spec.compute.inactivity_timeout.seconds == 600
    assert [c.name for c in api.commands] == [f"sandboxes/{sandbox_id}"] * 2
    assert api.commands[0].timeout == 30
    assert (first.status, first.exit_code, first.stdout) == ("completed", 0, "hello\n")


def test_close_deletes_the_sandbox_once():
    api = FakeSandboxAPI()
    session = _session(api)
    name = session.start()

    session.close()
    session.close()

    assert api.deleted == [name]
    assert session.name is None


def test_a_session_that_never_started_deletes_nothing():
    api = FakeSandboxAPI()
    with _session(api):
        pass
    assert api.created == [] and api.deleted == []


def test_a_sandbox_that_stops_while_starting_is_deleted_and_reported():
    api = FakeSandboxAPI(states=[SandboxState.SANDBOX_STATE_STOPPED])
    session = _session(api)

    with pytest.raises(SandboxError, match="not running"):
        session.start()

    assert len(api.deleted) == 1
    assert session.name is None


def test_a_sandbox_that_never_starts_times_out_and_is_deleted():
    api = FakeSandboxAPI(states=[SandboxState.SANDBOX_STATE_PENDING])
    ticks = iter(range(0, 10_000, 10))
    session = SandboxSession(
        api, start_timeout_seconds=30, sleep=lambda _s: None, clock=lambda: next(ticks)
    )

    with pytest.raises(SandboxError, match="did not start within 30s"):
        session.start()

    assert len(api.deleted) == 1


def test_a_forgotten_session_deletes_its_sandbox_when_collected():
    api = FakeSandboxAPI()
    session = _session(api)
    name = session.start()

    del session
    gc.collect()

    assert api.deleted == [name]


def test_an_already_deleted_sandbox_is_not_an_error():
    api = FakeSandboxAPI(delete_raises=NotFound("gone"))
    session = _session(api)
    session.start()
    session.close()  # does not raise
