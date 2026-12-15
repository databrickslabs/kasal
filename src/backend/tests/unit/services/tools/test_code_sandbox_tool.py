"""Code Sandbox: runs as a user, never as the app, and reports what it saved."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.services.sandbox import OutputFile, PythonRun, SandboxError
from src.services.sandbox.session import CommandResult
from src.services.tools import code_sandbox_tool as module
from src.services.tools.code_sandbox_tool import CodeSandboxTool, output_root

_APP = {
    "DATABRICKS_APP_NAME": "kasal",
    "DATABRICKS_APP_PORT": "8000",
    "DATABRICKS_WORKSPACE_ID": "123",
    "DATABRICKS_HOST": "https://example.com",
}


def _auth(method="obo"):
    return SimpleNamespace(
        auth_method=method, workspace_url="https://example.com", token="user-token"
    )


def _tool(**kwargs):
    return CodeSandboxTool.from_tool_config(
        {"output_volume": "/Volumes/main/team/files", **kwargs},
        user_token="user-token",
        group_id="grp-1",
    )


@pytest.fixture
def auth():
    """get_auth_context, as the tool calls it (through the async bridge)."""
    with (
        patch("src.services.tools.async_bridge.run_async_with_context") as bridge,
        patch("src.utils.databricks_auth.get_auth_context", MagicMock()),
    ):
        bridge.return_value = _auth()
        yield bridge


@pytest.fixture
def client():
    """The SDK client and its Config, patched: a real Config fetches host metadata."""
    with (
        patch("databricks.sdk.WorkspaceClient") as workspace_client,
        patch("databricks.sdk.config.Config") as config,
    ):
        workspace_client.config = config
        yield workspace_client


def _ran(
    stdout="done", files=(), status="completed", exit_code=0, truncated=False, **report
):
    result = CommandResult(status, exit_code, stdout, "", truncated)
    return PythonRun(
        result=result, stdout=stdout, files=list(files), listed=True, **report
    )


def test_it_runs_as_the_user_with_a_timeout_the_http_call_outlasts(auth, client):
    tool = _tool(timeout_seconds=200)
    with patch.object(module, "run_python", return_value=_ran()) as run:
        report = json.loads(tool._run(code="print(1)"))

    kwargs = client.config.call_args.kwargs
    assert kwargs["token"] == "user-token" and kwargs["auth_type"] == "pat"
    assert kwargs["http_timeout_seconds"] > 200
    assert client.call_args.kwargs == {"config": client.config.return_value}
    assert run.call_args.kwargs["timeout_seconds"] == 200
    assert report["status"] == "completed"


@pytest.mark.parametrize("method", ["service_principal", "spn", ""])
def test_it_never_runs_as_the_app_service_principal(auth, client, method):
    auth.return_value = _auth(method)
    with patch.object(module, "run_python") as run:
        message = _tool()._run(code="print(1)")

    assert "never runs as the app's service principal" in message
    run.assert_not_called()
    client.assert_not_called()


def test_a_pat_configured_for_the_teamspace_is_a_user_identity(auth, client):
    auth.return_value = _auth("pat")
    with patch.object(module, "run_python", return_value=_ran()):
        assert json.loads(_tool()._run(code="print(1)"))["status"] == "completed"


def test_without_credentials_it_says_so(auth, client):
    auth.return_value = None
    assert "No Databricks credentials" in _tool()._run(code="print(1)")


def test_one_sandbox_serves_the_whole_run(auth, client):
    tool = _tool()
    with patch.object(module, "run_python", return_value=_ran()) as run:
        tool._run(code="print(1)")
        tool._run(code="print(2)")

    assert client.call_count == 1
    sessions = {id(call.args[0]) for call in run.call_args_list}
    assert len(sessions) == 1
    dirs = {call.kwargs["output_dir"] for call in run.call_args_list}
    assert len(dirs) == 1
    (folder,) = dirs
    assert folder.startswith("/Volumes/main/team/files/sandbox/")


def test_files_and_output_come_back_to_the_agent(auth, client):
    saved = [OutputFile("/Volumes/main/team/files/sandbox/r/kpis.xlsx", 4096)]
    with patch.object(module, "run_python", return_value=_ran("x" * 5000, saved)):
        report = json.loads(_tool(max_output_chars=1000)._run(code="print(1)"))

    assert report["files"] == [{"path": saved[0].path, "bytes": 4096}]
    assert report["stdout"].startswith("x" * 1000)
    assert "more characters cut" in report["stdout"]
    assert report["output_dir"].startswith("/Volumes/main/team/files/sandbox/")


def test_a_sandbox_failure_is_a_message_not_a_crash(auth, client):
    with patch.object(module, "run_python", side_effect=SandboxError("quota")):
        assert "could not run the code: quota" in _tool()._run(code="print(1)")


@pytest.mark.parametrize("code", [None, "", "   "])
def test_no_code_is_refused_before_any_sandbox_starts(auth, client, code):
    assert _tool()._run(code=code) == "There is no code to run."
    auth.assert_not_called()


def test_close_deletes_the_run_s_sandbox(auth, client):
    tool = _tool()
    with patch.object(module, "run_python", return_value=_ran()):
        tool._run(code="print(1)")
    session = tool._session
    with patch.object(session, "close") as close:
        tool.close()
    close.assert_called_once()
    assert tool._session is None


# --- where files go ------------------------------------------------------------


def test_a_configured_volume_wins():
    assert output_root("/Volumes/main/team/files/", "grp") == "/Volumes/main/team/files"


@pytest.mark.parametrize(
    "path",
    ["/tmp/out", "/Volumes/main/team", "/Volumes/main/../etc/x", "Volumes/a/b/c"],
)
def test_only_a_volume_path_is_accepted(path):
    with pytest.raises(ValueError, match="output_volume"):
        output_root(path, "grp")


def test_a_misconfigured_volume_is_reported_to_the_agent(auth, client):
    assert "misconfigured" in _tool(output_volume="/tmp/x")._run(code="print(1)")


def test_without_a_volume_it_uses_the_installation_s_output_folder(monkeypatch):
    for key, value in {**_APP, "KASAL_OUTPUT_VOLUME": "/Volumes/c/s/out"}.items():
        monkeypatch.setenv(key, value)
    root = output_root("", "grp-1")
    assert root and root.startswith("/Volumes/c/s/out/kasal/")


def test_each_call_is_a_numbered_step_and_its_script_is_named(auth, client):
    tool = _tool()
    with patch.object(module, "run_python", return_value=_ran()) as run:
        first = json.loads(tool._run(code="print(1)"))
        second = json.loads(tool._run(code="print(2)"))

    assert [c.kwargs["step"] for c in run.call_args_list] == [1, 2]
    assert (first["code_file"], second["code_file"]) == (
        "code/step-01.py",
        "code/step-02.py",
    )


def test_a_volume_the_sandbox_cannot_write_is_explained(auth, client):
    """Seen live: the /Volumes mount refused with [Errno 126]."""
    ran = _ran(
        output_dir="/tmp/kasal-output",
        volume_error="OSError: [Errno 126] Required key not available",
        copied=False,
        copy_error="Error: permission denied",
    )
    with patch.object(module, "run_python", return_value=ran):
        report = json.loads(_tool()._run(code="print(1)"))

    assert report["output_dir"] == "/tmp/kasal-output"
    assert "Errno 126" in report["note"] and "WRITE VOLUME" in report["note"]


def test_a_volume_reached_through_the_files_api_needs_no_note(auth, client):
    ran = _ran(
        output_dir="/Volumes/main/team/files/sandbox/r",
        volume_error="OSError: [Errno 126] Required key not available",
        copied=True,
    )
    with patch.object(module, "run_python", return_value=ran):
        report = json.loads(_tool()._run(code="print(1)"))

    assert "note" not in report
    assert report["output_dir"] == "/Volumes/main/team/files/sandbox/r"


def test_outside_apps_and_unconfigured_there_is_nowhere_to_keep_files(
    auth, client, monkeypatch
):
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    tool = _tool(output_volume="")
    with patch.object(module, "run_python", return_value=_ran()) as run:
        report = json.loads(tool._run(code="print(1)"))
    assert run.call_args.kwargs["output_dir"] is None
    assert "files stay in the sandbox" in report["note"]


def test_policy_and_unknown_config_keys_never_reach_the_tool():
    tool = CodeSandboxTool.from_tool_config(
        {"requires_approval": True, "endpoint": "x", "timeout_seconds": 30},
        user_token=None,
        group_id=None,
    )
    assert tool.timeout_seconds == 30
