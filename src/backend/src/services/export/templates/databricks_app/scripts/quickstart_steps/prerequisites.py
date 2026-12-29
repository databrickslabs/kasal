"""Step 1: the tools quickstart needs — uv, Node.js and npm, and the Databricks CLI."""

import platform
import re
import subprocess
import sys

from scripts.quickstart_steps.console import (
    abort,
    command_exists,
    get_command_output,
    print_step,
    print_success,
)

TOOLS = ("uv", "node", "npm", "databricks")

# The Node.js lines Vite supports, as major -> lowest minor. 23 and later need
# no minimum; 21.x is an odd-numbered release Vite does not target at all.
_VITE_MIN_MINOR = {20: 19, 22: 12}

_TOO_OLD = (
    "Node.js {version} is too old for Vite (requires {wanted}+).\n"
    "  Your version: {version}\n"
    "  Run: nvm install {install}"
)


def check_prerequisites() -> dict[str, bool]:
    """Check which prerequisites are installed."""
    print_step("Checking prerequisites...")

    prereqs = {name: command_exists(name) for name in TOOLS}
    for name, installed in prereqs.items():
        if not installed:
            print(f"  {name} is not installed")
            continue
        try:
            version = get_command_output([name, "--version"])
        except (OSError, subprocess.CalledProcessError):
            print_success(f"{name} is installed")
        else:
            print_success(f"{name} is installed: {version}")

    return prereqs


def check_missing_prerequisites(prereqs: dict[str, bool]) -> list[str]:
    """Return list of missing prerequisites with install instructions."""
    missing = []

    if not prereqs["uv"]:
        missing.append(
            "uv - Install with: curl -LsSf https://astral.sh/uv/install.sh | sh"
        )

    if not prereqs["node"] or not prereqs["npm"]:
        missing.append(
            "Node.js 20 - Install with: nvm install 20 (or download from nodejs.org)"
        )

    if not prereqs["databricks"]:
        if platform.system() == "Darwin":
            missing.append(
                "Databricks CLI - Install with: brew install databricks/tap/databricks"
            )
        else:
            missing.append(
                "Databricks CLI - Install with: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh"
            )

    if missing:
        missing.append(
            "Note: These install commands are for Unix/macOS. For Windows, please visit the official documentation for each tool."
        )

    return missing


def node_version_problem(version_str: str) -> str | None:
    """Why ``version_str`` (``node --version`` output) cannot run Vite, or None.

    Vite requires Node.js >=20.19, >=22.12, or >=23. Output that is not a
    ``vX.Y.Z`` version is not judged.
    """
    match = re.match(r"v(\d+)\.(\d+)\.(\d+)", version_str)
    if not match:
        return None
    major, minor = int(match.group(1)), int(match.group(2))

    if major == 21:
        return (
            f"Node.js {version_str} is not supported by Vite (odd-numbered release).\n"
            "  Please install Node.js 20.19+, 22.12+, or 23+.\n"
            "  Run: nvm install 22"
        )
    if major in _VITE_MIN_MINOR:
        wanted = _VITE_MIN_MINOR[major]
        if minor >= wanted:
            return None
        return _TOO_OLD.format(
            version=version_str,
            wanted=f"{major}.{wanted}",
            install=f"{major}  (to get latest {major}.x)",
        )
    if major < 20:
        return _TOO_OLD.format(version=version_str, wanted="20.19", install="22")
    return None


def check_node_version() -> str | None:
    """Check if the installed Node.js version meets Vite's requirements.

    Returns None if the version is OK (or node is missing, which
    ``check_missing_prerequisites`` reports), or an error string if not.
    """
    if not command_exists("node"):
        return None
    try:
        version_str = get_command_output(["node", "--version"])
    except (OSError, subprocess.CalledProcessError):
        return None
    return node_version_problem(version_str)


def require_prerequisites() -> None:
    """Step 1: exit with install instructions when a tool is missing or Node is too old."""
    missing = check_missing_prerequisites(check_prerequisites())
    if missing:
        print_step("Missing prerequisites:")
        for item in missing:
            print(f"  • {item}")
        print("\nPlease install the missing prerequisites and run this script again.")
        sys.exit(1)

    node_error = check_node_version()
    if node_error:
        abort(f"Node.js version check failed:\n  {node_error}")
