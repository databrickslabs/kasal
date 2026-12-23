"""Build-time hooks for the `kasal` distribution.

Two hooks, both run by hatchling when the wheel (or the sdist) is built:

- ``BackendDependencies`` (metadata hook): the wheel's runtime requirements are
  the versions ``src/backend/uv.lock`` pins for the backend's runtime closure,
  written as exact ``==`` pins (see ``packaging/lock_requirements.py``). A
  resolver that starts from the wheel alone therefore installs what the repo
  tests, not whatever is newest on the index. The backend's ``pyproject.toml``
  still declares the ranges; the lock is what they resolve to.

- ``BuildInfo`` (build hook): the wheel carries ``kasal/_build_info.py`` with
  the git commit it was built from, so a headless run records which commit
  produced its results. Outside a git checkout (an sdist build) the value is
  None and the installed version is reported instead.
"""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface
from hatchling.metadata.plugin.interface import MetadataHookInterface

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "packaging"))

from lock_requirements import load_lock, runtime_requirements  # noqa: E402

BACKEND_LOCK = ROOT / "src" / "backend" / "uv.lock"

#: Where the build hook writes the commit, inside the wheel.
BUILD_INFO_TARGET = "kasal/_build_info.py"


class BackendDependencies(MetadataHookInterface):
    def update(self, metadata: dict) -> None:
        metadata["dependencies"] = runtime_requirements(load_lock(BACKEND_LOCK))


def git_commit(root: Path) -> str | None:
    """The short commit of the checkout at ``root``, ``-dirty`` when a tracked file
    differs from it; None outside a git checkout or without git."""
    git = shutil.which("git")
    if git is None:
        return None
    try:
        head = subprocess.run(
            [git, "rev-parse", "--short=9", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if head.returncode != 0 or not head.stdout.strip():
            return None
        changed = subprocess.run(
            [git, "status", "--porcelain", "--untracked-files=no"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    commit = head.stdout.strip()
    return f"{commit}-dirty" if changed.stdout.strip() else commit


def build_info_source(commit: str | None) -> str:
    return (
        '"""Written by hatch_build.py when this wheel was built. Do not edit."""\n\n'
        f"GIT_COMMIT: str | None = {commit!r}\n"
    )


class BuildInfo(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        if self.target_name != "wheel":
            return
        self._directory = Path(tempfile.mkdtemp(prefix="kasal-build-info-"))
        source = self._directory / "_build_info.py"
        source.write_text(build_info_source(git_commit(ROOT)), encoding="utf-8")
        build_data.setdefault("force_include", {})[str(source)] = BUILD_INFO_TARGET

    def finalize(
        self, version: str, build_data: dict[str, Any], artifact_path: str
    ) -> None:
        directory = getattr(self, "_directory", None)
        if directory is not None:
            shutil.rmtree(directory, ignore_errors=True)
