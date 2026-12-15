"""Run agent-written Python in a sandbox and report the files it wrote.

The agent's code travels in an environment variable (``KASAL_CODE``), not on
the command line, and runs under a small wrapper that:

* creates the output directory (``KASAL_OUTPUT_DIR``, a Unity Catalog volume
  path when one is configured), so the code only has to save into it;
* runs the code as ``__main__`` and prints any traceback to stderr;
* lists what is in the output directory afterwards and prints it as the last
  line of stdout, after a marker, so the caller can tell the agent (and the
  user) exactly which files now exist.

The wrapper itself is a string here: it executes inside the sandbox, never in
Kasal's own process.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from src.services.sandbox.session import CommandResult, SandboxSession

#: Precedes the JSON list of output files on the wrapper's last stdout line.
FILES_MARKER = "__KASAL_SANDBOX_FILES__"

#: Generous for agent code, and well under the 128 KiB a single environment
#: string may hold on Linux.
MAX_CODE_CHARS = 100_000

WRAPPER = (
    """
import json, os, sys, traceback
out = os.environ.get("KASAL_OUTPUT_DIR") or ""
if out:
    os.makedirs(out, exist_ok=True)
status = 0
try:
    exec(compile(os.environ["KASAL_CODE"], "<agent code>", "exec"), {"__name__": "__main__"})
except SystemExit as stop:
    status = stop.code if isinstance(stop.code, int) else (0 if stop.code is None else 1)
except BaseException:
    traceback.print_exc()
    status = 1
files = []
if out and os.path.isdir(out):
    for root, _dirs, names in os.walk(out):
        for item in sorted(names):
            path = os.path.join(root, item)
            files.append({"path": path, "bytes": os.path.getsize(path)})
sys.stdout.flush()
print("\\n"""
    + FILES_MARKER
    + """" + json.dumps(files))
sys.exit(status)
"""
)


@dataclass(frozen=True)
class OutputFile:
    path: str
    bytes: int


@dataclass(frozen=True)
class PythonRun:
    """A command result with the wrapper's file listing split off stdout."""

    result: CommandResult
    stdout: str
    files: List[OutputFile] = field(default_factory=list)
    #: False when the listing was lost (output truncated, process killed).
    listed: bool = False


def split_listing(stdout: str) -> tuple[str, List[OutputFile], bool]:
    """(the code's own stdout, the files it wrote, whether a listing was found)."""
    head, marker, tail = stdout.rpartition(FILES_MARKER)
    if not marker:
        return stdout, [], False
    try:
        entries = json.loads(tail.strip().splitlines()[0]) if tail.strip() else []
    except (ValueError, IndexError):
        return stdout, [], False
    files = [
        OutputFile(path=str(entry["path"]), bytes=int(entry["bytes"]))
        for entry in entries
        if isinstance(entry, dict) and "path" in entry and "bytes" in entry
    ]
    return head.rstrip("\n"), files, True


def run_python(
    session: SandboxSession,
    code: str,
    *,
    output_dir: Optional[str] = None,
    timeout_seconds: int = 120,
) -> PythonRun:
    """Run ``code`` with ``python3`` in ``session``'s sandbox."""
    if not code.strip():
        raise ValueError("There is no code to run.")
    if len(code) > MAX_CODE_CHARS:
        raise ValueError(
            f"The code is {len(code):,} characters; the limit is {MAX_CODE_CHARS:,}."
        )
    envs: Dict[str, str] = {"KASAL_CODE": code}
    if output_dir:
        envs["KASAL_OUTPUT_DIR"] = output_dir
    result = session.run(
        "python3", ["-c", WRAPPER], envs=envs, timeout_seconds=timeout_seconds
    )
    stdout, files, listed = split_listing(result.stdout)
    return PythonRun(result=result, stdout=stdout, files=files, listed=listed)
