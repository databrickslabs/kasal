"""Step 3: pick or create a Databricks CLI profile, log it in, and connect with it."""

import json

from scripts.quickstart_steps.console import (
    abort,
    print_error,
    print_step,
    print_success,
    print_troubleshooting_api,
    print_troubleshooting_auth,
    run_command,
)
from scripts.quickstart_steps.env_file import update_env_file

# How the Databricks SDK fails: API errors (``DatabricksError``) and network
# errors (``requests``) are IOError, i.e. OSError; a profile or auth
# configuration it cannot use is a ValueError.
SDK_ERRORS = (OSError, ValueError)


def get_databricks_profiles() -> list[dict[str, str]]:
    """Get list of existing Databricks profiles."""
    try:
        result = run_command(["databricks", "auth", "profiles"], check=False)
    except OSError:
        return []
    if result.returncode != 0 or not result.stdout.strip():
        return []

    # The first line is the header; the profile name is the first column.
    lines = result.stdout.strip().split("\n")
    return [
        {"name": line.split()[0], "line": line} for line in lines[1:] if line.strip()
    ]


def validate_profile(profile_name: str) -> bool:
    """Test if a Databricks profile is authenticated."""
    try:
        result = run_command(
            ["databricks", "current-user", "me"],
            check=False,
            env={"DATABRICKS_CONFIG_PROFILE": profile_name},
        )
    except OSError:
        return False
    return result.returncode == 0


def authenticate_profile(profile_name: str, host: str | None = None) -> bool:
    """Authenticate a Databricks profile."""
    print(f"\nAuthenticating profile '{profile_name}'...")
    print("You will be prompted to log in to Databricks in your browser.\n")

    cmd = ["databricks", "auth", "login", "--profile", profile_name]
    if host:
        cmd.extend(["--host", host])

    try:
        # Run interactively so user can see browser prompt
        result = run_command(cmd, check=False, show_output=True)
    except OSError as e:
        print_error(f"Authentication failed: {e}")
        return False
    return result.returncode == 0


def select_profile_interactive(profiles: list[dict[str, str]]) -> str:
    """Let user select a profile interactively."""
    print("\nFound existing Databricks profiles:\n")

    for i, profile in enumerate(profiles, 1):
        print(f"  {i}) {profile['line']}")

    print()

    while True:
        choice = input("Enter the number of the profile you want to use: ").strip()
        if not choice:
            print_error("Profile selection is required")
            continue

        try:
            index = int(choice) - 1
        except ValueError:
            print_error("Please enter a valid number")
            continue
        if 0 <= index < len(profiles):
            return profiles[index]["name"]
        print_error(f"Please choose a number between 1 and {len(profiles)}")


def _chosen_profile(profile_arg: str | None) -> str | None:
    """The profile named on the command line, else one picked from the existing ones."""
    if profile_arg:
        print(f"Using specified profile: {profile_arg}")
        return profile_arg

    profiles = get_databricks_profiles()
    if not profiles:
        return None
    profile_name = select_profile_interactive(profiles)
    print(f"\nSelected profile: {profile_name}")
    return profile_name


def _ensure_logged_in(profile_name: str) -> None:
    """Log ``profile_name`` in when it is not authenticated; exit when that fails."""
    if validate_profile(profile_name):
        print_success(f"Successfully validated profile '{profile_name}'")
        return

    print(f"Profile '{profile_name}' is not authenticated.")
    if not authenticate_profile(profile_name):
        abort(
            f"Failed to authenticate profile '{profile_name}'",
            print_troubleshooting_auth,
        )
    print_success(f"Successfully authenticated profile '{profile_name}'")


def _create_default_profile(host_arg: str | None) -> str:
    """Log a new DEFAULT profile in to ``host_arg`` (or a host the user types)."""
    print("No existing profiles found. Setting up Databricks authentication...")

    if host_arg:
        host = host_arg
        print(f"Using specified host: {host}")
    else:
        host = input(
            "\nPlease enter your Databricks host URL\n(e.g., https://your-workspace.cloud.databricks.com): "
        ).strip()
        if not host:
            abort("Databricks host is required")

    if not authenticate_profile("DEFAULT", host):
        abort("Databricks authentication failed", print_troubleshooting_auth)
    print_success("Successfully authenticated with Databricks")
    return "DEFAULT"


def setup_databricks_auth(
    profile_arg: str | None = None, host_arg: str | None = None
) -> str:
    """Set up Databricks authentication and return the profile name."""
    print_step("Setting up Databricks authentication...")

    profile_name = _chosen_profile(profile_arg)
    if profile_name:
        _ensure_logged_in(profile_name)
    else:
        profile_name = _create_default_profile(host_arg)

    update_env_file("DATABRICKS_CONFIG_PROFILE", profile_name)
    update_env_file("MLFLOW_TRACKING_URI", f'"databricks://{profile_name}"')
    print_success(f"Databricks profile '{profile_name}' saved to .env")

    return profile_name


def get_databricks_host(profile_name: str) -> str:
    """Get the Databricks workspace host URL from the profile ("" when unknown)."""
    try:
        result = run_command(
            [
                "databricks",
                "auth",
                "env",
                "--profile",
                profile_name,
                "--output",
                "json",
            ],
            check=False,
        )
    except OSError:
        return ""
    if result.returncode != 0:
        return ""
    try:
        env_vars = json.loads(result.stdout).get("env", {})
        return env_vars.get("DATABRICKS_HOST", "").rstrip("/")
    except (ValueError, AttributeError):
        return ""


def get_workspace_client(profile_name: str):
    """Create a WorkspaceClient with the given profile, or None when it can't be built."""
    try:
        from databricks.sdk import WorkspaceClient

        return WorkspaceClient(profile=profile_name)
    except (ImportError, *SDK_ERRORS):
        return None


def get_databricks_username(profile_name: str) -> str:
    """Get the current Databricks username; exit when the workspace can't say."""
    w = get_workspace_client(profile_name)
    if not w:
        abort(
            "Failed to get Databricks username: Could not connect to Databricks workspace",
            print_troubleshooting_api,
        )
    try:
        return w.current_user.me().user_name or ""
    except SDK_ERRORS as e:
        abort(f"Failed to get Databricks username: {e}", print_troubleshooting_api)


def announce_username(profile_name: str, lakebase_bound: bool) -> str:
    """Step 5 opener: who the profile is (also PGUSER when Lakebase is already bound)."""
    print_step("Getting Databricks username...")
    username = get_databricks_username(profile_name)
    print(f"Username: {username}")

    if lakebase_bound:
        update_env_file("PGUSER", username)
        print_success(f"PGUSER set to '{username}'")
    return username
