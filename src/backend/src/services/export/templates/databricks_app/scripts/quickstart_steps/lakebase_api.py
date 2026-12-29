"""Lakebase in the workspace: look an instance or endpoint up, or create a new project."""

import json

from scripts.quickstart_steps.auth import SDK_ERRORS, get_workspace_client
from scripts.quickstart_steps.console import (
    abort,
    databricks_api_get,
    print_error,
    print_success,
    run_command,
)

_NO_ACCESS_MARKERS = ("permission", "forbidden", "unauthorized")


class LakebaseOperationError(Exception):
    """A Lakebase create operation finished with an error."""


def _report_lookup_failure(
    stderr: str | None,
    messages: tuple[str, str, str],
    not_found_markers: tuple[str, ...] = ("not found",),
) -> None:
    """Print why a lookup failed; ``messages`` are the (not found, no access, other) texts."""
    error_msg = stderr.lower() if stderr else ""
    not_found, no_access, failed = messages
    if any(marker in error_msg for marker in not_found_markers):
        print_error(not_found)
    elif any(marker in error_msg for marker in _NO_ACCESS_MARKERS):
        print_error(no_access)
    else:
        print_error(f"{failed}: {stderr.strip() if stderr else 'Unknown error'}")


def validate_lakebase_instance(profile_name: str, lakebase_name: str) -> dict | None:
    """Validate that the Lakebase instance exists and user has access.

    Returns the instance info dict on success, None on failure.
    """
    print(f"Validating Lakebase instance '{lakebase_name}'...")

    result = run_command(
        [
            "databricks",
            "-p",
            profile_name,
            "database",
            "get-database-instance",
            lakebase_name,
            "--output",
            "json",
        ],
        check=False,
    )

    if result.returncode == 0:
        print_success(f"Lakebase instance '{lakebase_name}' validated")
        return json.loads(result.stdout)

    # Check if database command is not recognized (old CLI version)
    if 'unknown command "database" for "databricks"' in (result.stderr or ""):
        print_error(
            "The 'databricks database' command requires a newer version of the Databricks CLI."
        )
        print(
            "  Please upgrade: https://docs.databricks.com/dev-tools/cli/install.html"
        )
        return None

    _report_lookup_failure(
        result.stderr,
        (
            f"Lakebase instance '{lakebase_name}' not found. Please check the instance name.",
            f"No permission to access Lakebase instance '{lakebase_name}'",
            "Failed to validate Lakebase instance",
        ),
    )
    return None


def _endpoint_api_path(endpoint: str) -> str:
    """The API path of an endpoint: a full resource path, or a legacy short name."""
    if endpoint.startswith("projects/"):
        return f"/api/2.0/postgres/{endpoint}"
    return f"/api/2.0/postgres/endpoints/{endpoint}"


def _branch_and_host(endpoint_json: str) -> tuple[str, str]:
    """The (branch path, connection host) of an endpoint API response; "" when absent."""
    try:
        data = json.loads(endpoint_json)
        return data.get("parent", ""), data.get("status", {}).get("hosts", {}).get(
            "host", ""
        )
    except (ValueError, AttributeError):
        return "", ""


def _first_database(profile_name: str, branch: str) -> str:
    """The name of the branch's first database, or "" when it has none or the call failed."""
    result = databricks_api_get(profile_name, f"/api/2.0/postgres/{branch}/databases")
    if result.returncode != 0 or not result.stdout:
        return ""
    try:
        databases = json.loads(result.stdout).get("databases", [])
        return databases[0].get("name", "") if databases else ""
    except (ValueError, AttributeError, IndexError, KeyError):
        return ""


def validate_lakebase_autoscaling_endpoint(
    profile_name: str, endpoint: str
) -> dict | None:
    """Validate that the Lakebase autoscaling endpoint exists.

    Uses the postgres API to verify the endpoint, then fetches the branch and
    database paths needed for the DAB postgres resource in databricks.yml.

    Returns a dict with {"endpoint": str, "host": str, "branch": str, "database": str}
    on success, or None on failure.
    """
    print(f"Validating Lakebase autoscaling endpoint '{endpoint}'...")

    result = databricks_api_get(profile_name, _endpoint_api_path(endpoint))
    if result.returncode != 0:
        _report_lookup_failure(
            result.stderr,
            (
                f"Lakebase autoscaling endpoint '{endpoint}' not found.",
                f"No permission to access Lakebase endpoint '{endpoint}'",
                "Failed to validate Lakebase endpoint",
            ),
            not_found_markers=("not found", "404"),
        )
        return None

    print_success(f"Lakebase autoscaling endpoint '{endpoint}' validated")
    branch, host = _branch_and_host(result.stdout)
    if not branch:
        print_error(
            "Could not resolve branch path from endpoint response "
            "(missing 'parent' field). Please check the endpoint configuration."
        )
        return None

    database = _first_database(profile_name, branch)
    if not database:
        print_error(
            f"Could not resolve database from branch '{branch}' "
            "(the databases API returned no results). Please check the endpoint configuration."
        )
        return None

    return {"endpoint": endpoint, "host": host, "branch": branch, "database": database}


def fetch_autoscaling_endpoint_info(
    profile_name: str, project: str, branch: str
) -> tuple[str, str]:
    """Fetch endpoint info for an autoscaling Lakebase branch.

    Returns (endpoint_path, host) where:
    - endpoint_path is the full resource path (e.g. "projects/{id}/branches/{id}/endpoints/{id}")
    - host is the connection hostname (e.g. "ep-xxx.database.us-west-2.cloud.databricks.com")

    Returns ("", "") if not found.
    """
    result = databricks_api_get(
        profile_name,
        f"/api/2.0/postgres/projects/{project}/branches/{branch}/endpoints",
    )
    if result.returncode != 0 or not result.stdout:
        return "", ""
    try:
        endpoints = json.loads(result.stdout).get("endpoints", [])
        if not endpoints:
            return "", ""
        ep = endpoints[0]
        return ep.get("name", ""), ep.get("status", {}).get("hosts", {}).get("host", "")
    except (ValueError, AttributeError, IndexError, KeyError):
        return "", ""


def _wait_for(operation):
    """``operation.wait()``, with a failed operation raised as LakebaseOperationError.

    The SDK's long-running-operation waiter reports a failed operation (and one
    that finished with no response) as a bare ``Exception`` — it has no narrower
    type — so this is the one place that catches ``Exception``, and only around
    the wait.
    """
    try:
        return operation.wait()
    except Exception as exc:
        raise LakebaseOperationError(str(exc)) from exc


def _create_project_and_branch(w, name: str) -> tuple[str, str]:
    """Create project ``name`` with a non-expiring branch; return their short names."""
    from databricks.sdk.service.postgres import (
        Branch,
        BranchSpec,
        Project,
        ProjectSpec,
    )

    project = _wait_for(
        w.postgres.create_project(
            project=Project(spec=ProjectSpec(display_name=name)),
            project_id=name,
        )
    )
    project_short = project.name.removeprefix("projects/")
    print_success(f"Created project: {project_short}")

    branch_id = f"{name}-branch"
    branch = _wait_for(
        w.postgres.create_branch(
            parent=project.name,
            branch=Branch(spec=BranchSpec(no_expiry=True)),
            branch_id=branch_id,
        )
    )
    branch_name = (
        branch.name.split("/branches/")[-1]
        if "/branches/" in branch.name
        else branch_id
    )
    print_success(f"Created branch: {branch_name}")
    return project_short, branch_name


def create_lakebase_instance(profile_name: str, name: str | None = None) -> dict:
    """Create a new Lakebase autoscaling instance (project + branch).

    Args:
        name: Optional project name. If None, prompts the user via stdin.

    Returns:
        Dict with {"type": "autoscaling", "endpoint", "host", "branch", "database"}
    """
    w = get_workspace_client(profile_name)
    if not w:
        abort("Could not connect to Databricks. Check your CLI profile.")

    if name is None:
        name = input("Enter a name for the new Lakebase autoscaling project: ").strip()
    if not name:
        abort("Instance name is required")

    print(f"\nCreating Lakebase autoscaling project '{name}'...")
    try:
        project_short, branch_name = _create_project_and_branch(w, name)
    except (ImportError, LakebaseOperationError, *SDK_ERRORS) as e:
        abort(f"Failed to create Lakebase instance: {e}")

    # Fetch the endpoint info (which also resolves branch/database paths)
    endpoint_info = validate_lakebase_autoscaling_endpoint(
        profile_name,
        f"projects/{project_short}/branches/{branch_name}/endpoints/primary",
    )
    if not endpoint_info:
        abort(
            "Could not determine endpoint name for the created Lakebase instance.\n"
            "  Please find the endpoint name in the Databricks UI and use:\n"
            "  uv run quickstart --lakebase-autoscaling-endpoint <endpoint-name>"
        )

    return {"type": "autoscaling", **endpoint_info}
