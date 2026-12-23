#!/usr/bin/env python3
"""Build the pip wheel for Kasal.

    python src/package_pip.py            # build frontend if missing or stale, then wheel
    python src/package_pip.py --skip-frontend
    python src/package_pip.py --sdist    # also build the sdist
    python src/package_pip.py --skip-smoke

Steps: ensure src/frontend_static exists and is newer than every file in
src/frontend/src (running the npm lifecycle when not),
strip __pycache__ from the backend tree (hatch force-include copies verbatim),
then `uv build` at the repository root. The wheel lands in dist/. Last, the
wheel is smoke-tested: its file layout is checked, and it is installed into a
throwaway virtual environment where the `kasal` command and `kasal.sdk` have to
work (see smoke_test).
"""

import argparse
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"

# The lock-derived requirement list lives with the wheel's build hook, outside
# the package (packaging/lock_requirements.py).
sys.path.insert(0, str(ROOT / "packaging"))
import lock_requirements  # noqa: E402


def _stale(index: Path) -> bool:
    """True when a UI source file changed after the last frontend build."""
    built = index.stat().st_mtime
    sources = (SRC / "frontend" / "src").rglob("*")
    return any(f.is_file() and f.stat().st_mtime > built for f in sources)


def ensure_frontend(skip: bool) -> None:
    index = SRC / "frontend_static" / "index.html"
    if index.exists() and not _stale(index):
        print(f"frontend_static present and current: {index.parent}")
        return
    if skip:
        if not index.exists():
            sys.exit("src/frontend_static missing and --skip-frontend given")
        print("WARNING: packaging a frontend_static older than src/frontend/src")
        return
    print("Building frontend (npm run build in src/)…")
    npm_cmd = "npm.cmd" if sys.platform == "win32" else "npm"
    subprocess.run([npm_cmd, "run", "build"], cwd=str(SRC), check=True)
    if not index.exists():
        sys.exit(
            "frontend build finished but src/frontend_static/index.html is missing"
        )


def strip_pycache() -> None:
    removed = 0
    for cache in (SRC / "backend" / "src").rglob("__pycache__"):
        shutil.rmtree(cache, ignore_errors=True)
        removed += 1
    print(f"Removed {removed} __pycache__ dirs from the backend tree")


# What the wheel must contain, and the one top-level name it may add to
# site-packages. A missing entry is a wheel that installs and then fails at the
# first `kasal`, `kasal init` or `kasal run`.
REQUIRED_IN_WHEEL = (
    "kasal/cli.py",
    "kasal/sdk/__init__.py",
    "kasal/_app/src/main.py",
    "kasal/_app/frontend_static/index.html",
)
REQUIRED_PREFIXES = ("kasal/_examples/", "kasal/sdk/templates/")

# The only third-party packages the headless commands may import at module
# level. Installing just them keeps the smoke test to seconds, and proves that
# `kasal init`, `kasal validate` and `import kasal.sdk` do not pull in the
# backend (litellm, SQLAlchemy, ...), which would add its import time to every
# command. (databricks-sdk is imported inside the functions that sign in, so a
# command that reads no secret and opens no server never needs it.)
HEADLESS_DEPENDENCIES = ("pyyaml", "httpx")

# The commit the wheel was built from (printed; empty when it was built outside git).
BUILD_INFO_CHECK = "from kasal._build_info import GIT_COMMIT; print(GIT_COMMIT or '')"

# Run inside the smoke environment. Imports EVERY module of kasal.sdk, so an
# import added to any of them is exercised, not just what `import kasal.sdk`
# happens to load.
SMOKE_IMPORT = r"""
import importlib, importlib.util, pkgutil, sys
import kasal.sdk
failed = []
for module in pkgutil.walk_packages(kasal.sdk.__path__, "kasal.sdk."):
    try:
        importlib.import_module(module.name)
    except ImportError as error:
        failed.append(f"{module.name}: {error}")
if failed:
    sys.exit(
        "kasal.sdk does not import in an environment that has only "
        "its headless dependencies:\n  " + "\n  ".join(failed) + "\n"
        "Declare the package in src/backend/pyproject.toml and list it in "
        "HEADLESS_DEPENDENCIES (src/package_pip.py), or import it inside the "
        "function that needs it."
    )
assert importlib.util.find_spec("src") is None, "src is importable"
assert "src" not in sys.modules, "kasal.sdk imported the backend"
"""


def _metadata_lines(wheel: Path) -> list[str]:
    with zipfile.ZipFile(wheel) as archive:
        metadata = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        return archive.read(metadata).decode().splitlines()


def _canonical_requirement(line: str) -> str:
    """The requirement text with whitespace, quote style and parentheses removed.

    The build backend re-spells markers (it drops redundant parentheses), so the
    texts are compared with those removed. The check still catches a changed
    name, version or marker condition, which is what a stale lock would change.
    """
    return "".join(line.split()).replace('"', "'").replace("(", "").replace(")", "")


def check_wheel_pins(wheel: Path) -> None:
    """The wheel's Requires-Dist must be exactly the lock's runtime closure.

    The lock is read from src/backend/uv.lock, the same way the build hook reads
    it, so a wheel built from a stale lock, or one whose hook was bypassed, is
    refused here instead of installing newer packages.
    """
    expected = lock_requirements.runtime_requirements(
        lock_requirements.load_lock(SRC / "backend" / "uv.lock")
    )
    declared = [
        line.removeprefix("Requires-Dist: ")
        for line in _metadata_lines(wheel)
        if line.startswith("Requires-Dist: ")
    ]
    want = {_canonical_requirement(line) for line in expected}
    have = {_canonical_requirement(line) for line in declared}
    if want != have:
        sys.exit(
            "the wheel's Requires-Dist is not the lock's runtime closure: "
            f"missing {sorted(want - have)[:5]}, unexpected {sorted(have - want)[:5]}"
        )
    print(f"Wheel requirements equal uv.lock ({len(expected)} pinned packages)")


def check_wheel_layout(wheel: Path) -> None:
    """Fail when the wheel lacks a required file or adds a second top-level name."""
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
    missing = [name for name in REQUIRED_IN_WHEEL if name not in names]
    missing += [
        f"{prefix}*"
        for prefix in REQUIRED_PREFIXES
        if not any(name.startswith(prefix) for name in names)
    ]
    top_level = {name.split("/", 1)[0] for name in names}
    extra = sorted(
        name
        for name in top_level
        if name != "kasal" and not name.endswith(".dist-info")
    )
    if missing or extra:
        sys.exit(
            f"wheel layout is wrong: missing {missing or 'nothing'}; "
            f"unexpected top-level names {extra or 'none'}"
        )
    print(f"Wheel layout ok ({len(names)} files, one top-level package)")


def _distribution_name(requirement: str) -> str:
    """`PyYAML>=6.0` -> `pyyaml`: the name, compared as pip compares names."""
    name = re.match(r"[A-Za-z0-9._-]+", requirement.strip())
    return re.sub(r"[-_.]+", "-", name.group(0)).lower() if name else ""


def headless_requirements(wheel: Path) -> list[str]:
    """The wheel's own requirement lines for HEADLESS_DEPENDENCIES.

    Read from the wheel's metadata so the smoke test installs the versions the
    wheel declares, not whatever is newest. A package the wheel does not
    declare stops the build: `pip install kasal` would get it only while some
    other dependency happens to pull it in, and `kasal init` breaks the day
    that stops.
    """
    with zipfile.ZipFile(wheel) as archive:
        metadata = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        lines = archive.read(metadata).decode().splitlines()
    declared = {
        _distribution_name(requirement): requirement
        for requirement in (
            line.removeprefix("Requires-Dist: ").split(";")[0].strip()
            for line in lines
            if line.startswith("Requires-Dist: ")
        )
    }
    undeclared = [name for name in HEADLESS_DEPENDENCIES if name not in declared]
    if undeclared:
        sys.exit(
            f"the wheel does not declare {', '.join(undeclared)}, which the "
            "headless commands import. Add it to [project].dependencies in "
            "src/backend/pyproject.toml and run `uv lock` there."
        )
    return [declared[name] for name in HEADLESS_DEPENDENCIES]


def _run(command: list[str], *, cwd: str, allowed: tuple[int, ...] = (0,)) -> str:
    """Run one smoke-test command; exit on a bad status or a Python traceback.

    `cwd` is required: started from the repository root, Python finds the
    checkout's `src/` directory as a package, and the check that the wheel
    leaks no top-level `src` fails for a reason that has nothing to do with
    the wheel.
    """
    result = subprocess.run(command, capture_output=True, text=True, cwd=cwd)
    output = result.stdout + result.stderr
    # One line: an inline `python -c` script is shown by its first line only.
    shown = " ".join(
        [Path(command[0]).name, *(arg.strip().split("\n")[0] for arg in command[1:])]
    )
    if (
        result.returncode not in allowed
        or "Traceback (most recent call last)" in output
    ):
        sys.exit(f"smoke test failed: `{shown}` -> {result.returncode}\n{output}")
    print(f"  ok: {shown}")
    return output


def _tool(name: str) -> str:
    """The absolute path of a tool on PATH; exits with a clear message when missing."""
    path = shutil.which(name)
    if path is None:
        sys.exit(f"`{name}` is not on PATH")
    return path


def _checkout_commit() -> str | None:
    """The short commit of this checkout, None outside git."""
    git = shutil.which("git")
    if git is None:
        return None
    done = subprocess.run(
        [git, "rev-parse", "--short=9", "HEAD"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        return None
    return done.stdout.strip() or None


def smoke_test(wheel: Path, version: str) -> None:
    """Install the wheel into a clean environment and use it as a user would.

    Runs from the installed package, never the source tree: the working
    directory is the temporary one, so a file that only exists in the checkout
    cannot make the test pass.
    """
    check_wheel_layout(wheel)
    check_wheel_pins(wheel)
    uv = _tool("uv")
    with tempfile.TemporaryDirectory(prefix="kasal-smoke-") as tmp:
        env_dir = Path(tmp) / "venv"
        project = Path(tmp) / "project"
        bin_dir = env_dir / ("Scripts" if sys.platform == "win32" else "bin")
        python, kasal = str(bin_dir / "python"), str(bin_dir / "kasal")
        subprocess.run(
            [uv, "venv", "--python", "3.11", str(env_dir)], check=True, cwd=tmp
        )
        # Resolve the wheel's full requirements without installing them. The
        # backend's [tool.uv] settings do not reach the wheel, so a conflict
        # they would hide (one dependency pinning another below what Kasal
        # needs) shows up only here, and it is fatal: a wheel that does not
        # resolve cannot be installed by a plain pip.
        resolved = subprocess.run(
            [uv, "pip", "install", "--python", python, "--dry-run", str(wheel)],
            capture_output=True,
            text=True,
            cwd=tmp,
        )
        if resolved.returncode != 0:
            sys.exit(
                "The wheel's requirements do not resolve, so a plain `pip install` "
                f"of it fails:\n{resolved.stdout}{resolved.stderr}"
            )
        print("Wheel requirements resolve")
        subprocess.run(
            [uv, "pip", "install", "--python", python, "--no-deps", str(wheel)],
            check=True,
            cwd=tmp,
        )
        subprocess.run(
            [uv, "pip", "install", "--python", python, *headless_requirements(wheel)],
            check=True,
            cwd=tmp,
        )
        print("Smoke test (installed wheel):")
        if version not in _run([kasal, "--version"], cwd=tmp):
            sys.exit(f"`kasal --version` does not report {version}")
        _run([kasal, "--help"], cwd=tmp)
        _run([python, "-c", SMOKE_IMPORT], cwd=tmp)
        built = _run([python, "-c", BUILD_INFO_CHECK], cwd=tmp).strip()
        expected = _checkout_commit()
        if expected and not built.startswith(expected):
            sys.exit(f"the wheel says commit {built!r}, the checkout is {expected!r}")
        print(f"  ok: wheel built from commit {built or 'unknown'}")
        _run([kasal, "init", str(project)], cwd=tmp)
        if not (project / "kasal.yml").is_file():
            sys.exit("`kasal init` did not write kasal.yml")
        # benchmark_deploy really deploys (dry_run: false), so validation wants a
        # warehouse in the scaffold; the smoke test supplies one, and checks the rest.
        settings_file = project / "kasal.yml"
        settings_file.write_text(
            settings_file.read_text().replace(
                'warehouse_id: ""', 'warehouse_id: "smoke-warehouse"'
            )
        )
        # A new project is valid as written: its example ids and empty
        # warehouse are reported as warnings, which do not change the exit
        # code. Exit 2 here means the scaffold `kasal init` writes is broken.
        checked = _run([kasal, "validate", "-f", str(project / "kasal.yml")], cwd=tmp)
        if "OK" not in checked:
            sys.exit(f"`kasal validate` passed without saying so:\n{checked}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-frontend", action="store_true")
    parser.add_argument("--sdist", action="store_true")
    parser.add_argument(
        "--skip-smoke",
        action="store_true",
        help="Do not install and exercise the built wheel",
    )
    args = parser.parse_args()

    ensure_frontend(args.skip_frontend)
    strip_pycache()
    build_args = ["uv", "build"] + ([] if args.sdist else ["--wheel"])
    subprocess.run(build_args, cwd=str(ROOT), check=True)
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    built = sorted((ROOT / "dist").glob(f"kasal-{version}[-.]*"))
    wheels = [path for path in built if path.suffix == ".whl"]
    if not wheels:
        sys.exit(f"no kasal {version} wheel produced")
    if args.skip_smoke:
        print("WARNING: wheel was not smoke-tested (--skip-smoke)")
    else:
        smoke_test(wheels[0], version)
    print(f"\nBuilt: {', '.join(str(path) for path in built)}")
    print(f"Install locally:  pip install {wheels[0]}")
    # Name the files: dist/ keeps older versions, which PyPI refuses to re-upload.
    print(f"Publish to PyPI:  uv publish dist/kasal-{version}*  (needs a PyPI token)")


if __name__ == "__main__":
    main()
