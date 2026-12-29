#!/usr/bin/env python3
"""
Quickstart setup script for Databricks agent development.

NOTE: Keep this comment up to date when editing the script or its steps
(one module per step in scripts/quickstart_steps/).

Steps:
  1. Check prerequisites — uv, Node.js (>=20.19/22.12/23), npm, Databricks CLI.
     Exit if any are missing or Node version is unsupported by Vite.
  2. Set up .env — copy .env.example → .env (or create a minimal one).
  3. Databricks auth — use --profile if provided, otherwise list existing profiles
     for interactive selection, or create a new DEFAULT profile with --host / prompt.
     Validate the profile; authenticate via OAuth if invalid. Save profile to .env.
  4. App binding (optional) — if --app-name is provided (or entered interactively),
     update databricks.yml with the app name, then fetch the app's resources via API.
     If the app has an experiment resource, use that ID instead of creating a new one.
     If the app has a postgres or database resource, build the lakebase config from it
     (and resolve the endpoint name for local dev .env via the API).
  5. MLflow experiment — if not already set from app resources (step 4), get username,
     seed MLFLOW_EXPERIMENT_ID from databricks.yml if not in .env, then create or
     reuse an experiment. Update .env and databricks.yml.
  6. Lakebase setup — skip if already resolved from app resources (step 4).
     Otherwise: if the template requires Lakebase (has LAKEBASE_* in databricks.yml)
     or CLI flags are provided, set up via CLI args or interactive selection.
     For non-memory templates, optionally offer Lakebase for chat UI history.
     Update databricks.yml resources and env vars.
  7. Print summary with links to experiment and Lakebase.

Usage:
    uv run quickstart [OPTIONS]

Options:
    --profile NAME    Use specified Databricks profile (non-interactive)
    --host URL        Databricks workspace URL (for initial setup)
    --lakebase-provisioned-name NAME   Provisioned Lakebase instance name
    --lakebase-autoscaling-endpoint NAME  Autoscaling Lakebase endpoint name
    --lakebase-create-new NAME  Create a new Lakebase autoscaling project with this name
    --skip-lakebase   Skip Lakebase setup (non-interactive / CI use)
    --app-name NAME   Existing Databricks app name to bind this bundle to
    -h, --help        Show this help message
"""

import argparse
import sys

from scripts.quickstart_steps.app_binding import bind_existing_app
from scripts.quickstart_steps.auth import announce_username, setup_databricks_auth
from scripts.quickstart_steps.bundle_yml import update_databricks_yml_lakebase
from scripts.quickstart_steps.console import print_header, print_step
from scripts.quickstart_steps.env_file import setup_env_file
from scripts.quickstart_steps.experiment import setup_experiment
from scripts.quickstart_steps.lakebase_setup import (
    LakebaseFlags,
    choose_lakebase,
    lakebase_memory_required,
)
from scripts.quickstart_steps.prerequisites import require_prerequisites
from scripts.quickstart_steps.summary import print_summary

EXAMPLES = """
Examples:
    uv run quickstart                    # Interactive setup
    uv run quickstart --profile DEFAULT  # Use existing profile (non-interactive)
    uv run quickstart --host https://...  # Set up new profile with host
    uv run quickstart --lakebase-provisioned-name my-db   # Provisioned Lakebase
    uv run quickstart --lakebase-autoscaling-endpoint my-endpoint  # Autoscaling
    uv run quickstart --lakebase-create-new my-new-project  # Provision a new Lakebase
    uv run quickstart --app-name my-existing-app  # Bind to existing Databricks app
    uv run quickstart --skip-lakebase    # Skip Lakebase setup
        """


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Quickstart setup for Databricks agent development",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=EXAMPLES,
    )
    parser.add_argument(
        "--profile",
        help="Use specified Databricks profile (non-interactive)",
        metavar="NAME",
    )
    parser.add_argument(
        "--host",
        help="Databricks workspace URL (for initial setup)",
        metavar="URL",
    )
    parser.add_argument(
        "--lakebase-provisioned-name",
        help="Provisioned Lakebase instance name (non-interactive)",
        metavar="NAME",
    )
    parser.add_argument(
        "--lakebase-autoscaling-endpoint",
        help="Autoscaling Lakebase endpoint name",
        metavar="NAME",
    )
    parser.add_argument(
        "--lakebase-create-new",
        help="Create a new Lakebase autoscaling project with this name (non-interactive)",
        metavar="NAME",
    )
    parser.add_argument(
        "--skip-lakebase",
        action="store_true",
        help="Skip Lakebase setup (non-interactive / CI use)",
    )
    parser.add_argument(
        "--app-name",
        help="Existing Databricks app name to bind this bundle to",
        metavar="NAME",
    )
    return parser


def run(args: argparse.Namespace) -> None:
    """The quickstart steps, in order (see the module docstring)."""
    print_header("Agent on Apps - Quickstart Setup")

    require_prerequisites()
    setup_env_file()
    profile_name = setup_databricks_auth(args.profile, args.host)
    binding = bind_existing_app(profile_name, args.app_name)

    username = announce_username(profile_name, bool(binding.lakebase_config))
    experiment = setup_experiment(profile_name, username, binding.experiment_id)

    flags = LakebaseFlags(
        provisioned_name=args.lakebase_provisioned_name,
        autoscaling_endpoint=args.lakebase_autoscaling_endpoint,
        create_new=args.lakebase_create_new,
    )
    memory_required = lakebase_memory_required(flags)
    if binding.lakebase_config:
        print_step("Using Lakebase config from app resources")
        lakebase_config = binding.lakebase_config
    else:
        lakebase_config = choose_lakebase(
            profile_name, username, flags, memory_required, args.skip_lakebase
        )
    if lakebase_config:
        update_databricks_yml_lakebase(lakebase_config)

    print_summary(profile_name, experiment, lakebase_config, memory_required)


def main() -> None:
    args = build_parser().parse_args()
    try:
        run(args)
    except KeyboardInterrupt:
        print("\n\nSetup cancelled.")
        sys.exit(1)


if __name__ == "__main__":
    main()
