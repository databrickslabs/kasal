"""Step 6: the Lakebase the app uses — from the flags, the .env or a prompt — saved to .env."""

import sys
from dataclasses import dataclass
from pathlib import Path

from scripts.quickstart_steps.console import (
    abort,
    print_error,
    print_step,
    print_success,
)
from scripts.quickstart_steps.env_file import (
    get_env_value,
    save_postgres_env,
    update_env_file,
)
from scripts.quickstart_steps.lakebase_api import (
    create_lakebase_instance,
    validate_lakebase_autoscaling_endpoint,
    validate_lakebase_instance,
)

_NO_PGHOST = (
    "Could not resolve PGHOST from endpoint. "
    "Local PostgreSQL connections may not work until PGHOST is set manually in .env."
)


@dataclass(frozen=True)
class LakebaseFlags:
    """The Lakebase named on the command line, if any (at most one is used)."""

    provisioned_name: str | None = None
    autoscaling_endpoint: str | None = None
    create_new: str | None = None

    def given(self) -> bool:
        return bool(
            self.provisioned_name or self.autoscaling_endpoint or self.create_new
        )


def check_lakebase_required() -> bool:
    """Check if databricks.yml has Lakebase configuration (provisioned or autoscaling)."""
    databricks_yml = Path("databricks.yml")
    if not databricks_yml.exists():
        return False

    content = databricks_yml.read_text()
    return (
        "LAKEBASE_INSTANCE_NAME" in content
        or "LAKEBASE_AUTOSCALING_ENDPOINT" in content
    )


def lakebase_memory_required(flags: LakebaseFlags) -> bool:
    """Whether the agent needs Lakebase for memory (else it is optional, for chat history)."""
    return flags.given() or check_lakebase_required()


def get_existing_lakebase_config() -> dict | None:
    """Read existing Lakebase config from .env, if any.

    Returns:
        Dict with either:
        - {"type": "autoscaling", "endpoint": str}
        - {"type": "provisioned", "instance_name": str}
        - None if no Lakebase config found
    """
    endpoint = get_env_value("LAKEBASE_AUTOSCALING_ENDPOINT")
    if endpoint:
        return {"type": "autoscaling", "endpoint": endpoint}

    instance_name = get_env_value("LAKEBASE_INSTANCE_NAME")
    if instance_name:
        return {"type": "provisioned", "instance_name": instance_name}

    return None


def validate_lakebase_config(profile_name: str, config: dict) -> bool:
    """Validate that an existing Lakebase config from .env is accessible in the current workspace."""
    if config["type"] == "provisioned":
        return (
            validate_lakebase_instance(profile_name, config["instance_name"])
            is not None
        )
    if config["type"] == "autoscaling":
        return (
            validate_lakebase_autoscaling_endpoint(profile_name, config["endpoint"])
            is not None
        )
    return False


def _ask_one_or_two() -> str:
    while True:
        choice = input("Enter your choice (1 or 2): ").strip()
        if choice in ("1", "2"):
            return choice
        print_error("Please enter 1 or 2")


def _ask_required(prompt: str, missing: str) -> str:
    answer = input(prompt).strip()
    if not answer:
        abort(missing)
    return answer


def select_lakebase_interactive(profile_name: str) -> dict:
    """Interactive Lakebase setup.

    Flow:
    1. New or existing?
    2. New -> Create autoscaling project + branch, return endpoint
    3. Existing -> Autoscaling endpoint or provisioned?

    Returns:
        Dict with either:
        - {"type": "provisioned", "instance_name": str}
        - {"type": "autoscaling", "endpoint": str, ...}
    """
    print("\nLakebase Setup")
    print("  1) Create a new Lakebase instance")
    print("  2) Use an existing Lakebase instance")
    print()

    if _ask_one_or_two() == "1":
        return create_lakebase_instance(profile_name)

    print("\nWhat type of Lakebase instance?")
    print(
        "  See https://docs.databricks.com/aws/en/oltp/#feature-comparison for details."
    )
    print("  1) Autoscaling (recommended)")
    print("  2) Provisioned")
    print()

    if _ask_one_or_two() == "2":
        name = _ask_required(
            "\nEnter the provisioned Lakebase instance name: ",
            "Instance name is required",
        )
        return {"type": "provisioned", "instance_name": name}

    endpoint = _ask_required(
        "\nEnter the autoscaling Lakebase endpoint name: ", "Endpoint name is required"
    )
    return {"type": "autoscaling", "endpoint": endpoint}


def _save_autoscaling(
    endpoint: str, host: str, username: str, missing_host: str | None
) -> None:
    update_env_file("LAKEBASE_AUTOSCALING_ENDPOINT", endpoint)
    update_env_file("LAKEBASE_INSTANCE_NAME", "")
    save_postgres_env(host, username, missing_host)
    print_success(f"Lakebase autoscaling endpoint saved to .env: {endpoint}")


def use_provisioned(profile_name: str, instance_name: str, username: str) -> dict:
    """Validate a provisioned instance and save it to .env; exit when it is unusable."""
    instance_info = validate_lakebase_instance(profile_name, instance_name)
    if not instance_info:
        sys.exit(1)
    update_env_file("LAKEBASE_INSTANCE_NAME", instance_name)
    update_env_file("LAKEBASE_AUTOSCALING_ENDPOINT", "")
    print_success(f"Lakebase instance name '{instance_name}' saved to .env")

    save_postgres_env(
        instance_info.get("read_write_dns", ""),
        username,
        "Could not get read_write_dns from Lakebase instance",
    )
    return {"type": "provisioned", "instance_name": instance_name}


def use_autoscaling(profile_name: str, endpoint: str, username: str) -> dict:
    """Validate an autoscaling endpoint and save it to .env; exit when it is unusable."""
    endpoint_info = validate_lakebase_autoscaling_endpoint(profile_name, endpoint)
    if not endpoint_info:
        sys.exit(1)
    _save_autoscaling(endpoint, endpoint_info["host"], username, _NO_PGHOST)
    return {"type": "autoscaling", **endpoint_info}


def setup_lakebase(
    profile_name: str,
    username: str,
    flags: LakebaseFlags | None = None,
    purpose: str = "memory",
) -> dict:
    """Set up Lakebase instance.

    Args:
        flags: the Lakebase named on the command line; without one, the user is asked.
        purpose: "memory" for agent memory templates, "ui" for chat UI conversation history.

    Returns:
        Dict with either:
        - {"type": "provisioned", "instance_name": str}
        - {"type": "autoscaling", "endpoint": str, "host", "branch", "database"}
    """
    flags = flags or LakebaseFlags()
    if purpose == "ui":
        print_step("Setting up Lakebase for chat UI conversation history...")
    else:
        print_step("Setting up Lakebase instance for agent memory...")

    if flags.create_new:
        print(f"Creating new Lakebase autoscaling project: {flags.create_new}")
        selection = create_lakebase_instance(profile_name, flags.create_new)
        _save_autoscaling(selection["endpoint"], selection["host"], username, None)
        return selection
    if flags.provisioned_name:
        print(f"Using provided provisioned Lakebase instance: {flags.provisioned_name}")
        return use_provisioned(profile_name, flags.provisioned_name, username)
    if flags.autoscaling_endpoint:
        print(f"Using autoscaling Lakebase endpoint: {flags.autoscaling_endpoint}")
        return use_autoscaling(profile_name, flags.autoscaling_endpoint, username)

    selection = select_lakebase_interactive(profile_name)
    if selection["type"] == "provisioned":
        return use_provisioned(profile_name, selection["instance_name"], username)
    return use_autoscaling(profile_name, selection["endpoint"], username)


def _reusable_config(profile_name: str) -> dict | None:
    """The Lakebase already in .env, when the workspace still has it."""
    existing = get_existing_lakebase_config()
    if existing and validate_lakebase_config(profile_name, existing):
        print_step("Reusing existing Lakebase config from .env")
        return existing
    return None


def _offer_chat_history_lakebase(profile_name: str, username: str) -> dict | None:
    print_step("Optional: Set up Lakebase for chat UI")
    print("The built-in chat UI can save conversation history across sessions")
    print("if connected to Lakebase. This is for the UI to persist chats —")
    print("not for the agent itself.")
    answer = input("Set up Lakebase for chat history? [Y/n]: ").strip().lower()
    if answer == "n":
        return None
    return setup_lakebase(profile_name, username, purpose="ui")


def choose_lakebase(
    profile_name: str,
    username: str,
    flags: LakebaseFlags,
    memory_required: bool,
    skip_lakebase: bool,
) -> dict | None:
    """Step 6 when the app binding brought no Lakebase: reuse the .env's, or set one up.

    Lakebase named by a flag is always set up fresh. A template that needs it for
    memory gets one; otherwise it is offered for chat history unless skipped.
    """
    if memory_required:
        existing = None if flags.given() else _reusable_config(profile_name)
        return existing or setup_lakebase(
            profile_name, username, flags, purpose="memory"
        )
    if skip_lakebase:
        return None
    return _reusable_config(profile_name) or _offer_chat_history_lakebase(
        profile_name, username
    )
