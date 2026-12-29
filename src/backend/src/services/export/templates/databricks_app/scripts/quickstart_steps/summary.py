"""Step 7: what quickstart set up, with links into the workspace."""

from scripts.quickstart_steps.auth import get_databricks_host
from scripts.quickstart_steps.console import print_header


def _lakebase_line(lakebase_config: dict, purpose: str, host: str) -> str:
    if lakebase_config["type"] == "provisioned":
        lakebase_name = lakebase_config["instance_name"]
        line = f"\n\n✓ Lakebase for {purpose}: {lakebase_name}"
        if host:
            line += f"\n  {host}/lakebase/provisioned/{lakebase_name}"
        return line
    if "endpoint" in lakebase_config:
        return f"\n\n✓ Lakebase for {purpose}: endpoint {lakebase_config['endpoint']}"
    if "branch" in lakebase_config:
        return f"\n\n✓ Lakebase for {purpose}: {lakebase_config['branch']}"
    return f"\n\n✓ Lakebase for {purpose}: autoscaling"


def setup_summary(
    profile_name: str,
    experiment: tuple[str, str],
    host: str,
    lakebase_config: dict | None,
    memory_required: bool,
) -> str:
    """The closing summary: the profile, the (name, id) ``experiment``, the Lakebase."""
    experiment_name, experiment_id = experiment
    summary = f"""
✓ Prerequisites verified (uv, Node.js, Databricks CLI)
✓ Databricks authenticated with profile: {profile_name}
✓ Configuration files created (.env)

✓ MLflow experiment set up for tracing and evaluation: {experiment_name}
✓ Experiment ID: {experiment_id}"""

    if host and experiment_id:
        summary += f"\n  {host}/ml/experiments/{experiment_id}"

    if lakebase_config:
        purpose = "agent memory" if memory_required else "chat UI conversation history"
        summary += _lakebase_line(lakebase_config, purpose, host)

    summary += "\nNext step: Run 'uv run start-app' to start the agent locally\n"
    return summary


def print_summary(
    profile_name: str,
    experiment: tuple[str, str],
    lakebase_config: dict | None,
    memory_required: bool,
) -> None:
    """Step 7: print the summary, linking into the profile's workspace."""
    host = get_databricks_host(profile_name)
    print_header("Setup Complete!")
    print(
        setup_summary(profile_name, experiment, host, lakebase_config, memory_required)
    )
