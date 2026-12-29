"""Terminal output and the shell commands every quickstart step runs."""

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from typing import NoReturn


def print_header(text: str) -> None:
    """Print a section header."""
    print(f"\n{'=' * 67}")
    print(text)
    print("=" * 67)


def print_step(text: str) -> None:
    """Print a step indicator."""
    print(f"\n{text}")


def print_success(text: str) -> None:
    """Print a success message."""
    print(f"✓ {text}")


def print_error(text: str) -> None:
    """Print an error message."""
    print(f"✗ {text}", file=sys.stderr)


def print_troubleshooting_auth() -> None:
    print("\nTroubleshooting tips:")
    print("  • Ensure you have network connectivity to your Databricks workspace")
    print("  • Try running 'databricks auth login' manually to see detailed errors")
    print("  • Check that your workspace URL is correct")
    print("  • If using a browser for OAuth, ensure popups are not blocked")


def print_troubleshooting_api() -> None:
    print("\nTroubleshooting tips:")
    print(
        "  • Your authentication token may have expired - try 'databricks auth login' to refresh"
    )
    print("  • Verify your profile is valid with 'databricks auth profiles'")
    print("  • Check network connectivity to your Databricks workspace")


def abort(message: str, hint: Callable[[], None] | None = None) -> NoReturn:
    """Print ``message`` and the troubleshooting ``hint``, then exit with status 1."""
    print_error(message)
    if hint is not None:
        hint()
    sys.exit(1)


def command_exists(cmd: str) -> bool:
    """Check if a command exists in PATH."""
    return shutil.which(cmd) is not None


def run_command(
    cmd: list[str],
    capture_output: bool = True,
    check: bool = True,
    env: dict[str, str] | None = None,
    show_output: bool = False,
) -> subprocess.CompletedProcess:
    """Run a command and return the result."""
    merged_env = {**os.environ, **(env or {})}
    if show_output:
        return subprocess.run(cmd, check=check, env=merged_env)
    return subprocess.run(
        cmd, capture_output=capture_output, text=True, check=check, env=merged_env
    )


def get_command_output(cmd: list[str], env: dict[str, str] | None = None) -> str:
    """Run a command and return its stdout."""
    result = run_command(cmd, env=env)
    return result.stdout.strip()


def databricks_api_get(profile_name: str, api_path: str) -> subprocess.CompletedProcess:
    """``databricks -p <profile> api get <api_path> --output json``; a failure is in the result."""
    return run_command(
        [
            "databricks",
            "-p",
            profile_name,
            "api",
            "get",
            api_path,
            "--output",
            "json",
        ],
        check=False,
    )
