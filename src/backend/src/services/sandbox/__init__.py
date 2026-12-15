"""Databricks Sandbox (Beta): isolated compute for code an agent writes.

A capability package (see ``services/CLAUDE.md``): it may be used from any
execution path and imports none of them. ``session`` is the only module that
calls the sandbox API; ``python_run`` runs agent code under a wrapper that
reports the files it wrote. Which identity a sandbox runs as is the caller's
decision (``services/tools/code_sandbox_tool.py`` requires a user's).
"""

from src.services.sandbox.python_run import (
    FILES_MARKER,
    LOCAL_OUTPUT_DIR,
    MAX_CODE_CHARS,
    Listing,
    OutputFile,
    PythonRun,
    run_python,
    split_listing,
)
from src.services.sandbox.session import (
    NAME_PREFIX,
    CommandResult,
    SandboxError,
    SandboxSession,
)

__all__ = [
    "FILES_MARKER",
    "LOCAL_OUTPUT_DIR",
    "MAX_CODE_CHARS",
    "Listing",
    "NAME_PREFIX",
    "CommandResult",
    "OutputFile",
    "PythonRun",
    "SandboxError",
    "SandboxSession",
    "run_python",
    "split_listing",
]
