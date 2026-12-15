"""run_python: the wrapper the agent's code runs under, and its report.

The wrapper executes inside the sandbox; here it runs on the local
interpreter, on trivial code, to check its contract exactly. PATH is reduced
so no ``databricks`` CLI is found, which is the copy-failure case.
"""

import json
import os
import stat
import subprocess
import sys

import pytest

from src.services.sandbox.python_run import (
    FILES_MARKER,
    MAX_CODE_CHARS,
    WRAPPER,
    run_python,
    split_listing,
)
from src.services.sandbox.session import CommandResult


def _wrapped(code, target=None, local=None, step=1):
    env = {"KASAL_CODE": code, "KASAL_STEP": str(step), "PATH": "/usr/bin:/bin"}
    if target:
        env["KASAL_OUTPUT_DIR"] = str(target)
    if local:
        env["KASAL_LOCAL_OUTPUT_DIR"] = str(local)
    return subprocess.run(
        [sys.executable, "-c", WRAPPER],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


_SAVE_CSV = (
    "import os\n"
    "path = os.path.join(os.environ['KASAL_OUTPUT_DIR'], 'report.csv')\n"
    "open(path, 'w').write('a,b\\n1,2\\n')\n"
    "print('total', 3)\n"
)


def test_the_code_runs_saves_itself_and_lists_what_it_wrote(tmp_path):
    out = tmp_path / "run"
    done = _wrapped(_SAVE_CSV, out, tmp_path / "local", step=2)

    listing = split_listing(done.stdout)
    assert done.returncode == 0
    assert listing.found and listing.stdout == "total 3"
    paths = {f.path: f.bytes for f in listing.files}
    assert paths[str(out / "report.csv")] == 8
    assert (out / "code" / "step-02.py").read_text() == _SAVE_CSV
    assert listing.report["output_dir"] == str(out)
    assert "volume_error" not in listing.report


def test_a_volume_the_sandbox_cannot_write_never_stops_the_code(tmp_path):
    """Seen live: /Volumes refused with [Errno 126] and the code never ran."""
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(stat.S_IRUSR | stat.S_IXUSR)
    if os.access(locked, os.W_OK):  # running as root: permissions do not bind
        pytest.skip("cannot make an unwritable directory as this user")
    local = tmp_path / "local"
    try:
        done = _wrapped(_SAVE_CSV, locked / "run", local)
    finally:
        locked.chmod(stat.S_IRWXU)

    listing = split_listing(done.stdout)
    assert done.returncode == 0 and listing.stdout == "total 3"
    assert "PermissionError" in listing.report["volume_error"]
    # The copy through the CLI fails here (no databricks on PATH): reported.
    assert listing.report["copied"] is False
    assert listing.report["copy_error"]
    assert listing.report["output_dir"] == str(local)
    assert {f.path for f in listing.files} == {
        str(local / "report.csv"),
        str(local / "code" / "step-01.py"),
    }


def test_without_a_volume_the_files_stay_in_the_sandbox(tmp_path):
    local = tmp_path / "local"
    done = _wrapped(_SAVE_CSV, None, local)

    listing = split_listing(done.stdout)
    assert listing.report["output_dir"] == str(local)
    assert (local / "report.csv").exists()


def test_an_exception_is_a_traceback_and_a_failure(tmp_path):
    done = _wrapped("raise ValueError('bad input')", tmp_path / "run", tmp_path / "l")

    assert done.returncode == 1
    assert "ValueError: bad input" in done.stderr
    assert split_listing(done.stdout).found  # the report is still printed


def test_the_code_s_own_exit_code_is_kept(tmp_path):
    local = tmp_path / "local"
    assert _wrapped("import sys; sys.exit(3)", local=local).returncode == 3
    assert _wrapped("import sys; sys.exit()", local=local).returncode == 0


def test_a_lost_report_is_reported_as_such():
    assert split_listing("no marker here").found is False
    assert split_listing(f"x\n{FILES_MARKER}not json").found is False
    assert split_listing(f"x\n{FILES_MARKER}[]").found is False  # old list shape


class FakeSession:
    def __init__(self, stdout):
        self.stdout, self.calls = stdout, []

    def run(self, cmd, args, *, envs=None, timeout_seconds=120):
        self.calls.append((cmd, args, envs, timeout_seconds))
        return CommandResult("completed", 0, self.stdout, "", False)


def test_run_python_passes_code_and_step_by_environment_and_reads_the_report():
    report = {
        "files": [{"path": "/Volumes/c/s/v/run/a.xlsx", "bytes": 10}],
        "output_dir": "/Volumes/c/s/v/run",
        "volume_error": "OSError: [Errno 126] Required key not available",
        "copied": True,
    }
    session = FakeSession(f"42\n{FILES_MARKER}{json.dumps(report)}\n")

    run = run_python(
        session,
        "print(42)",
        output_dir="/Volumes/c/s/v/run",
        timeout_seconds=30,
        step=3,
    )

    cmd, args, envs, timeout = session.calls[0]
    assert (cmd, args, timeout) == ("python3", ["-c", WRAPPER], 30)
    assert envs == {
        "KASAL_CODE": "print(42)",
        "KASAL_STEP": "3",
        "KASAL_OUTPUT_DIR": "/Volumes/c/s/v/run",
    }
    assert run.stdout == "42" and run.listed
    assert [f.path for f in run.files] == ["/Volumes/c/s/v/run/a.xlsx"]
    assert (run.output_dir, run.copied) == ("/Volumes/c/s/v/run", True)
    assert "Errno 126" in run.volume_error


@pytest.mark.parametrize("code", ["", "   ", "x" * (MAX_CODE_CHARS + 1)])
def test_no_code_or_too_much_code_never_reaches_the_sandbox(code):
    session = FakeSession("")
    with pytest.raises(ValueError):
        run_python(session, code)
    assert session.calls == []
