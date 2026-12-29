"""The bundle's ``databricks.yml``: the app name, the experiment, and the Lakebase it uses."""

from pathlib import Path

from ruamel.yaml import YAML
from ruamel.yaml.scalarstring import DoubleQuotedScalarString
from scripts.quickstart_steps.bundle_lakebase import (
    replace_lakebase_env_vars,
    replace_lakebase_resource,
)
from scripts.quickstart_steps.console import print_success

DATABRICKS_YML = Path("databricks.yml")


def _load_yml(path: Path):
    """Load a YAML file in round-trip mode (preserves comments and formatting)."""
    yaml = YAML()
    yaml.preserve_quotes = True
    yaml.indent(sequence=4, offset=2)
    with open(path) as f:
        return yaml, yaml.load(f)  # fmt: skip # ruamel round-trip loader, project file — nosemgrep: tmp.databricks.deserialization.yaml-unsafe-load


def _save_yml(yaml: YAML, data, path: Path) -> None:
    """Write YAML back to file using the same loader instance (preserves formatting)."""
    with open(path, "w") as f:
        yaml.dump(data, f)


def _app_resources(data) -> list:
    """Every resource entry of every app in the bundle."""
    apps = data.get("resources", {}).get("apps", {})
    return [
        resource
        for app_val in apps.values()
        for resource in app_val.get("resources", [])
    ]


def get_databricks_yml_experiment_id() -> str:
    """Read the experiment_id already written into databricks.yml, if any.

    Returns the experiment_id string, or "" if not set / file missing.
    Useful for re-running quickstart against a previously-configured app so we
    can skip experiment creation and reuse the existing ID.
    """
    if not DATABRICKS_YML.exists():
        return ""
    _, data = _load_yml(DATABRICKS_YML)
    for resource in _app_resources(data):
        if "experiment" in resource:
            exp_id = resource["experiment"].get("experiment_id", "")
            if exp_id and str(exp_id).strip():
                return str(exp_id).strip()
    return ""


def update_databricks_yml_experiment(experiment_id: str) -> None:
    """Update databricks.yml to set the experiment ID in the app resource."""
    if not DATABRICKS_YML.exists():
        return

    yaml, data = _load_yml(DATABRICKS_YML)
    for resource in _app_resources(data):
        if "experiment" in resource:
            resource["experiment"]["experiment_id"] = DoubleQuotedScalarString(
                experiment_id
            )
    _save_yml(yaml, data, DATABRICKS_YML)
    print_success("Updated databricks.yml with experiment ID")


def update_databricks_yml_app_name(
    app_name: str, budget_policy_id: str | None = None
) -> str:
    """Update the app name field in databricks.yml.

    Args:
        app_name: New app name to set (e.g. "agent-my-app")
        budget_policy_id: Optional budget policy ID to set on the app

    Returns:
        The bundle resource key (resources.apps.<key>), or "" if file not found.
    """
    if not DATABRICKS_YML.exists():
        return ""

    yaml, data = _load_yml(DATABRICKS_YML)
    apps = data.get("resources", {}).get("apps", {})
    if not apps:
        return ""

    app_key = next(iter(apps))
    app_map = apps[app_key]
    app_map["name"] = DoubleQuotedScalarString(app_name)

    if budget_policy_id:
        if "budget_policy_id" not in app_map:
            app_map.insert(
                1, "budget_policy_id", DoubleQuotedScalarString(budget_policy_id)
            )
        else:
            app_map["budget_policy_id"] = DoubleQuotedScalarString(budget_policy_id)

    _save_yml(yaml, data, DATABRICKS_YML)
    print_success(f"Updated databricks.yml app name to '{app_name}'")
    return app_key


def update_databricks_yml_lakebase(lakebase_config: dict) -> None:
    """Update databricks.yml: keep only the relevant Lakebase env vars and resources."""
    if not DATABRICKS_YML.exists():
        return

    content = DATABRICKS_YML.read_text()
    updated = replace_lakebase_env_vars(content, lakebase_config)
    updated = replace_lakebase_resource(updated, lakebase_config)
    if updated != content:
        DATABRICKS_YML.write_text(updated)
        print_success("Updated databricks.yml with Lakebase config")
