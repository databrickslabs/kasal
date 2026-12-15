"""Run agent-written Python in a sandbox and report what it left behind.

The agent's code travels in an environment variable (``KASAL_CODE``), not on
the command line, and runs under a small wrapper that:

* picks the output directory: the run's folder on a Unity Catalog volume
  (``KASAL_OUTPUT_DIR``) when the sandbox can write there, else a folder in
  the sandbox. A volume the sandbox cannot use never stops the code: the
  ``/Volumes`` mount can refuse a credential (seen live as
  ``[Errno 126] Required key not available``), and the reason is reported;
* saves the code itself as ``code/step-NN.py`` in that directory, so the user
  gets the exact scripts that ran next to what they produced;
* runs the code as ``__main__`` and prints any traceback to stderr;
* when it had to fall back, copies the folder to the volume through the
  Files API with the sandbox's own signed-in ``databricks`` CLI, which does
  not depend on the mount;
* prints the file listing and those outcomes as the last stdout line, after a
  marker.

The wrapper is a string here: it executes inside the sandbox, never in
Kasal's own process.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from src.services.sandbox.session import CommandResult, SandboxSession

#: Precedes the JSON report on the wrapper's last stdout line.
FILES_MARKER = "__KASAL_SANDBOX_FILES__"

#: Where output goes inside the sandbox when the volume cannot be written.
#: It lasts for the run (one sandbox), not beyond it.
LOCAL_OUTPUT_DIR = "/tmp/kasal-output"

#: Generous for agent code, and well under the 128 KiB a single environment
#: string may hold on Linux.
MAX_CODE_CHARS = 100_000

WRAPPER = """
import json, os, subprocess, sys, traceback
target = os.environ.get("KASAL_OUTPUT_DIR") or ""
local = os.environ.get("KASAL_LOCAL_OUTPUT_DIR") or "@LOCAL@"
step = int(os.environ.get("KASAL_STEP") or "1")
report = {"volume_dir": target or None}
out = local
if target:
    try:
        os.makedirs(target, exist_ok=True)
        out = target
    except OSError as error:
        report["volume_error"] = type(error).__name__ + ": " + str(error)
os.makedirs(os.path.join(out, "code"), exist_ok=True)
os.environ["KASAL_OUTPUT_DIR"] = out
code = os.environ["KASAL_CODE"]
with open(os.path.join(out, "code", "step-%02d.py" % step), "w") as script:
    script.write(code)
status = 0
try:
    exec(compile(code, "<agent code>", "exec"), {"__name__": "__main__"})
except SystemExit as stop:
    status = stop.code if isinstance(stop.code, int) else (0 if stop.code is None else 1)
except BaseException:
    traceback.print_exc()
    status = 1
sys.stdout.flush()
sys.stderr.flush()
if target and out != target:
    try:
        copy = subprocess.run(
            ["databricks", "fs", "cp", "--recursive", "--overwrite", out, "dbfs:" + target],
            capture_output=True, text=True, timeout=300,
        )
        report["copied"] = copy.returncode == 0
        if copy.returncode:
            report["copy_error"] = (copy.stderr or copy.stdout or "")[-500:]
    except (OSError, subprocess.SubprocessError) as error:
        report["copied"] = False
        report["copy_error"] = type(error).__name__ + ": " + str(error)
files = []
for root, _dirs, names in os.walk(out):
    for item in sorted(names):
        path = os.path.join(root, item)
        size = os.path.getsize(path)
        if report.get("copied"):
            path = target + path[len(out):]
        files.append({"path": path, "bytes": size})
report["files"] = files
report["output_dir"] = target if (out == target or report.get("copied")) else out
print("\\n@MARKER@" + json.dumps(report))
sys.exit(status)
""".replace("@MARKER@", FILES_MARKER).replace("@LOCAL@", LOCAL_OUTPUT_DIR)


@dataclass(frozen=True)
class OutputFile:
    path: str
    bytes: int


@dataclass(frozen=True)
class PythonRun:
    """A command result with the wrapper's report split off stdout."""

    result: CommandResult
    stdout: str
    files: List[OutputFile] = field(default_factory=list)
    #: False when the report was lost (output truncated, process killed).
    listed: bool = False
    #: Where the files are: the volume folder, or a folder in the sandbox.
    output_dir: Optional[str] = None
    #: Why the volume could not be written directly, if it could not.
    volume_error: Optional[str] = None
    #: After a fallback: whether the copy to the volume worked, and why not.
    copied: Optional[bool] = None
    copy_error: Optional[str] = None


@dataclass(frozen=True)
class Listing:
    stdout: str
    files: List[OutputFile] = field(default_factory=list)
    found: bool = False
    report: Dict[str, object] = field(default_factory=dict)


def split_listing(stdout: str) -> Listing:
    """The code's own stdout, and the wrapper's report, if one was printed."""
    head, marker, tail = stdout.rpartition(FILES_MARKER)
    if not marker:
        return Listing(stdout=stdout)
    try:
        parsed = json.loads(tail.strip().splitlines()[0]) if tail.strip() else {}
    except (ValueError, IndexError):
        return Listing(stdout=stdout)
    if not isinstance(parsed, dict):
        return Listing(stdout=stdout)
    entries = parsed.get("files")
    files = [
        OutputFile(path=str(entry["path"]), bytes=int(entry["bytes"]))
        for entry in (entries if isinstance(entries, list) else [])
        if isinstance(entry, dict) and "path" in entry and "bytes" in entry
    ]
    return Listing(stdout=head.rstrip("\n"), files=files, found=True, report=parsed)


def _text(report: Dict[str, object], key: str) -> Optional[str]:
    value = report.get(key)
    return str(value) if value is not None else None


def run_python(
    session: SandboxSession,
    code: str,
    *,
    output_dir: Optional[str] = None,
    timeout_seconds: int = 120,
    step: int = 1,
) -> PythonRun:
    """Run ``code`` with ``python3`` in ``session``'s sandbox."""
    if not code.strip():
        raise ValueError("There is no code to run.")
    if len(code) > MAX_CODE_CHARS:
        raise ValueError(
            f"The code is {len(code):,} characters; the limit is {MAX_CODE_CHARS:,}."
        )
    envs: Dict[str, str] = {"KASAL_CODE": code, "KASAL_STEP": str(step)}
    if output_dir:
        envs["KASAL_OUTPUT_DIR"] = output_dir
    result = session.run(
        "python3", ["-c", WRAPPER], envs=envs, timeout_seconds=timeout_seconds
    )
    listing = split_listing(result.stdout)
    report = listing.report
    copied = report.get("copied")
    return PythonRun(
        result=result,
        stdout=listing.stdout,
        files=listing.files,
        listed=listing.found,
        output_dir=_text(report, "output_dir"),
        volume_error=_text(report, "volume_error"),
        copied=copied if isinstance(copied, bool) else None,
        copy_error=_text(report, "copy_error"),
    )
