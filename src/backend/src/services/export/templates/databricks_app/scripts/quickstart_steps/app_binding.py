"""Step 4 (optional): bind the bundle to an app made in the Databricks UI, reusing its resources.

Binding early lets the app's experiment and Lakebase take precedence over
creating fresh ones in the steps after it.
"""

import json
import sys
from dataclasses import dataclass

from scripts.quickstart_steps.bundle_yml import update_databricks_yml_app_name
from scripts.quickstart_steps.console import print_step, print_success, run_command
from scripts.quickstart_steps.env_file import PG_DATABASE, update_env_file
from scripts.quickstart_steps.lakebase_api import (
    fetch_autoscaling_endpoint_info,
    validate_lakebase_instance,
)


@dataclass
class AppBinding:
    """What an existing app already has, for the steps after binding (empty when unbound)."""

    lakebase_config: dict | None = None
    experiment_id: str | None = None


def ask_app_name(app_name_arg: str | None) -> str | None:
    """The app to bind to: the flag, else (in a terminal) one the user types."""
    if app_name_arg or not sys.stdin.isatty():
        return app_name_arg

    print_step("Optional: Bind to an existing Databricks app")
    print("If you created an app via the Databricks UI before cloning this template,")
    print("you can bind this bundle to it to avoid a 'app already exists' error.")
    answer = input(
        "Enter the existing app name to bind to (or press Enter to skip): "
    ).strip()
    return answer or None


def get_app_resources(profile_name: str, app_name: str) -> list[dict]:
    """Fetch resources from an existing Databricks app.

    Returns the resources list from the apps API, or empty list on failure.
    """
    print(f"Fetching resources from app '{app_name}'...")
    result = run_command(
        ["databricks", "-p", profile_name, "apps", "get", app_name, "--output", "json"],
        check=False,
    )
    if result.returncode != 0:
        print(
            f"  Could not fetch app details: "
            f"{result.stderr.strip() if result.stderr else 'Unknown error'}"
        )
        return []
    try:
        data = json.loads(result.stdout)
        resources = data.get("resources", [])
        if resources:
            print_success(f"Found {len(resources)} resource(s) in app '{app_name}'")
        else:
            print(f"  App '{app_name}' has no resources configured")
        return resources
    except (json.JSONDecodeError, KeyError):
        return []


def _experiment_id(experiment: dict) -> str | None:
    exp_id = experiment.get("experiment_id", "")
    if exp_id:
        print_success(f"Found experiment ID from app: {exp_id}")
    return exp_id or None


def _resolve_endpoint(profile_name: str, lakebase_config: dict) -> None:
    """Add the branch's endpoint path and host, and save them for local runs."""
    parts = lakebase_config.get("branch", "").split("/")
    if len(parts) < 4 or parts[0] != "projects" or parts[2] != "branches":
        return
    endpoint_path, endpoint_host = fetch_autoscaling_endpoint_info(
        profile_name, parts[1], parts[3]
    )
    if not endpoint_path:
        return

    lakebase_config["endpoint"] = endpoint_path
    lakebase_config["host"] = endpoint_host
    update_env_file("LAKEBASE_AUTOSCALING_ENDPOINT", endpoint_path)
    print_success(f"Lakebase endpoint '{endpoint_path}' saved to .env")
    if endpoint_host:
        update_env_file("PGHOST", endpoint_host)
        print_success(f"PGHOST set to '{endpoint_host}'")


def _lakebase_from_postgres(profile_name: str, postgres: dict) -> dict:
    """The autoscaling Lakebase of an app's ``postgres`` resource."""
    lakebase_config = {"type": "autoscaling"}
    for key in ("branch", "database"):
        if postgres.get(key):
            lakebase_config[key] = postgres[key]

    _resolve_endpoint(profile_name, lakebase_config)
    update_env_file("LAKEBASE_INSTANCE_NAME", "")
    update_env_file("PGDATABASE", PG_DATABASE)
    print_success("Using postgres resource from app")
    return lakebase_config


def _lakebase_from_database(profile_name: str, database: dict) -> dict | None:
    """The provisioned Lakebase of an app's ``database`` resource (None without a name)."""
    instance_name = database.get("instance_name", "")
    if not instance_name:
        return None

    update_env_file("LAKEBASE_INSTANCE_NAME", instance_name)
    update_env_file("LAKEBASE_AUTOSCALING_ENDPOINT", "")
    # Resolve PGHOST from the provisioned instance
    instance_info = validate_lakebase_instance(profile_name, instance_name)
    pg_host = instance_info.get("read_write_dns", "") if instance_info else ""
    if pg_host:
        update_env_file("PGHOST", pg_host)
        print_success(f"PGHOST set to '{pg_host}'")
    update_env_file("PGDATABASE", PG_DATABASE)
    print_success(f"Using database resource from app: {instance_name}")
    return {"type": "provisioned", "instance_name": instance_name}


def apply_app_resources(profile_name: str, resources: list[dict]) -> AppBinding:
    """The experiment and Lakebase among an app's resources (a later resource wins)."""
    binding = AppBinding()
    for resource in resources:
        if "experiment" in resource:
            binding.experiment_id = (
                _experiment_id(resource["experiment"]) or binding.experiment_id
            )
        if "postgres" in resource:
            binding.lakebase_config = _lakebase_from_postgres(
                profile_name, resource["postgres"]
            )
        if "database" in resource:
            binding.lakebase_config = (
                _lakebase_from_database(profile_name, resource["database"])
                or binding.lakebase_config
            )
    return binding


def bind_existing_app(profile_name: str, app_name_arg: str | None) -> AppBinding:
    """Step 4: point databricks.yml at the existing app and take over its resources."""
    app_name = ask_app_name(app_name_arg)
    if not app_name:
        return AppBinding()

    bundle_key = update_databricks_yml_app_name(app_name)
    binding = apply_app_resources(
        profile_name, get_app_resources(profile_name, app_name)
    )

    print("\nTo bind this bundle to your existing app, run:")
    if bundle_key:
        print(
            f"  databricks bundle deployment bind {bundle_key} {app_name} --auto-approve"
        )
    print("  databricks bundle deploy")
    return binding
