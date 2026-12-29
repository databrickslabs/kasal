"""Step 5: the MLflow experiment the app traces to — the bound app's, or one made for the user."""

import secrets

from scripts.quickstart_steps.auth import SDK_ERRORS, get_workspace_client
from scripts.quickstart_steps.bundle_yml import (
    get_databricks_yml_experiment_id,
    update_databricks_yml_experiment,
)
from scripts.quickstart_steps.console import (
    abort,
    print_step,
    print_success,
    print_troubleshooting_api,
)
from scripts.quickstart_steps.env_file import get_env_value, update_env_file


def _experiment_name(w, experiment_id: str) -> str | None:
    """The name of experiment ``experiment_id``, or None when it has none."""
    exp = w.experiments.get_experiment(experiment_id=experiment_id).experiment
    return exp.name if exp and exp.name else None


def _reusable_experiment(w) -> tuple[str, str] | None:
    """(name, id) of the experiment already in .env, when it still exists."""
    existing_id = get_env_value("MLFLOW_EXPERIMENT_ID")
    if not existing_id:
        return None
    try:
        name = _experiment_name(w, existing_id)
    except SDK_ERRORS as e:
        print(f"Could not read experiment {existing_id}: {e}")
        name = None
    if name:
        print_success(f"Reusing existing experiment '{name}' (ID: {existing_id})")
        return name, existing_id
    print("Existing experiment not found or invalid, creating a new one...")
    return None


def _create_experiment(w, name: str) -> str:
    experiment_id = w.experiments.create_experiment(name=name).experiment_id or ""
    print_success(f"Created experiment '{name}' with ID: {experiment_id}")
    return experiment_id


def create_mlflow_experiment(profile_name: str, username: str) -> tuple[str, str]:
    """Create (or reuse) an MLflow experiment and return (name, id)."""
    print_step("Setting up MLflow experiment...")

    w = get_workspace_client(profile_name)
    if not w:
        abort("Could not connect to Databricks workspace", print_troubleshooting_api)

    reused = _reusable_experiment(w)
    if reused:
        return reused

    experiment_name = f"/Users/{username}/agents-on-apps"
    try:
        return experiment_name, _create_experiment(w, experiment_name)
    except SDK_ERRORS as e:
        print(f"Could not create '{experiment_name}': {e}")

    # Name already exists, try with random suffix
    print("Experiment name already exists, creating with random suffix...")
    experiment_name = f"/Users/{username}/agents-on-apps-{secrets.token_hex(4)}"
    try:
        return experiment_name, _create_experiment(w, experiment_name)
    except SDK_ERRORS as e:
        abort(f"Failed to create MLflow experiment: {e}", print_troubleshooting_api)


def _display_name(profile_name: str, experiment_id: str) -> str:
    """The experiment's name for the summary, else its id."""
    w = get_workspace_client(profile_name)
    if not w:
        return experiment_id
    try:
        return _experiment_name(w, experiment_id) or experiment_id
    except SDK_ERRORS as e:
        print(f"Could not resolve experiment name: {e}")
        return experiment_id


def setup_experiment(
    profile_name: str, username: str, app_experiment_id: str | None
) -> tuple[str, str]:
    """Step 5: (name, id) of the app's experiment, recorded in .env and databricks.yml.

    A bound app's experiment wins; otherwise one is reused or created.
    """
    if app_experiment_id:
        experiment_name = _display_name(profile_name, app_experiment_id)
        update_env_file("MLFLOW_EXPERIMENT_ID", app_experiment_id)
        update_databricks_yml_experiment(app_experiment_id)
        print_success(f"Using experiment ID from app: {app_experiment_id}")
        return experiment_name, app_experiment_id

    # Seed MLFLOW_EXPERIMENT_ID from databricks.yml if not already in .env.
    # This handles the case where the user created the app via the Databricks UI,
    # downloaded the template (which has the experiment_id in databricks.yml already),
    # and is now running quickstart for the first time locally.
    if not get_env_value("MLFLOW_EXPERIMENT_ID"):
        yml_experiment_id = get_databricks_yml_experiment_id()
        if yml_experiment_id:
            update_env_file("MLFLOW_EXPERIMENT_ID", yml_experiment_id)

    experiment_name, experiment_id = create_mlflow_experiment(profile_name, username)
    update_env_file("MLFLOW_EXPERIMENT_ID", experiment_id)
    print_success("Updated .env with experiment ID")
    update_databricks_yml_experiment(experiment_id)
    return experiment_name, experiment_id
