"""run_python: the wrapper the agent's code runs under, and its file listing.

The wrapper executes inside the sandbox; here it runs on the local
interpreter, on trivial code, to check its contract exactly.
"""

import json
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


def _wrapped(code, output_dir=None):
    env = {"KASAL_CODE": code, "PATH": "/usr/bin:/bin"}
    if output_dir:
        env["KASAL_OUTPUT_DIR"] = str(output_dir)
    return subprocess.run(
        [sys.executable, "-c", WRAPPER],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_the_wrapper_runs_the_code_and_lists_what_it_saved(tmp_path):
    out = tmp_path / "run"
    code = (
        "import os\n"
        "path = os.path.join(os.environ['KASAL_OUTPUT_DIR'], 'report.csv')\n"
        "open(path, 'w').write('a,b\\n1,2\\n')\n"
        "print('total', 3)\n"
    )
    done = _wrapped(code, out)

    stdout, files, listed = split_listing(done.stdout)
    assert done.returncode == 0
    assert listed and stdout == "total 3"
    assert [(f.path, f.bytes) for f in files] == [(str(out / "report.csv"), 8)]


def test_an_exception_is_a_traceback_and_a_failure(tmp_path):
    done = _wrapped("raise ValueError('bad input')", tmp_path)

    assert done.returncode == 1
    assert "ValueError: bad input" in done.stderr
    assert split_listing(done.stdout)[2]  # still lists the (empty) directory


def test_the_code_s_own_exit_code_is_kept():
    assert _wrapped("import sys; sys.exit(3)").returncode == 3
    assert _wrapped("import sys; sys.exit()").returncode == 0


def test_a_lost_listing_is_reported_as_such():
    assert split_listing("no marker here") == ("no marker here", [], False)
    assert split_listing(f"x\n{FILES_MARKER}not json")[2] is False


class FakeSession:
    def __init__(self, stdout):
        self.stdout, self.calls = stdout, []

    def run(self, cmd, args, *, envs=None, timeout_seconds=120):
        self.calls.append((cmd, args, envs, timeout_seconds))
        return CommandResult("completed", 0, self.stdout, "", False)


def test_run_python_passes_the_code_by_environment_and_splits_the_listing():
    listing = json.dumps([{"path": "/Volumes/c/s/v/a.xlsx", "bytes": 10}])
    session = FakeSession(f"42\n{FILES_MARKER}{listing}\n")

    run = run_python(
        session, "print(42)", output_dir="/Volumes/c/s/v/run", timeout_seconds=30
    )

    cmd, args, envs, timeout = session.calls[0]
    assert (cmd, args, timeout) == ("python3", ["-c", WRAPPER], 30)
    assert envs == {"KASAL_CODE": "print(42)", "KASAL_OUTPUT_DIR": "/Volumes/c/s/v/run"}
    assert run.stdout == "42" and run.listed
    assert [f.path for f in run.files] == ["/Volumes/c/s/v/a.xlsx"]


@pytest.mark.parametrize("code", ["", "   ", "x" * (MAX_CODE_CHARS + 1)])
def test_no_code_or_too_much_code_never_reaches_the_sandbox(code):
    session = FakeSession("")
    with pytest.raises(ValueError):
        run_python(session, code)
    assert session.calls == []
