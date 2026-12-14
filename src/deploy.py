#!/usr/bin/env python3
"""Deploy Kasal to Databricks Apps from Git.

Databricks Apps clones the repository and deploys ``src/`` (``source_code_path``)
from a branch, tag or commit. Nothing is built or uploaded locally: on a Git
deployment ``src/package.json`` builds the frontend on Databricks and
``src/entrypoint.py`` installs the locked backend dependencies with uv at
startup. Only what is PUSHED is deployed.

The app itself (Git repository, resources, user API scopes, compute,
telemetry) is defined in a config file — see ``deploy.config.example.yaml``.
The script creates the app if it is missing, otherwise updates only the fields
the config declares and that differ, then deploys and starts it.

    python src/deploy.py --profile <PROFILE>                      # current branch
    python src/deploy.py --profile <PROFILE> --tag marketplace-v2.0.0
    python src/deploy.py --profile <PROFILE> --dry-run
    python src/deploy.py --profile <PROFILE> --init-config <app> > src/deploy.config.yaml
"""

import argparse
import datetime
import logging
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.apps import (
    App,
    AppDeployment,
    AppDeploymentState,
    GitSource,
)

from deploy_config import (
    changed_fields,
    check_ref_is_pushed,
    dump_app_config,
    load_deploy_config,
    resolve_git_ref,
)
from deploy_lakebase import describe, ensure_database, grant_app_access, plan_lakebase
from deployment_resources import database_key, validate_resources

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger("deploy")

SRC_DIR = Path(__file__).resolve().parent
REPO_ROOT = SRC_DIR.parent
DEFAULT_CONFIG = SRC_DIR / "deploy.config.yaml"


def wait_for_deployment(client, app_name, deployment_id,
                        timeout_seconds=3600, interval_seconds=30):
    """Poll an app deployment until it reaches a terminal state.

    The SDK waiter (``waiter.result()``) gives up after 20 minutes, but a large
    source tree can take longer than that to download/build server-side — the
    deployment keeps running and usually still succeeds. This polls the
    deployment status directly so a slow-but-successful deploy isn't reported as
    a failure. Returns True only if the deployment ends in the SUCCEEDED state.
    """
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            dep = client.apps.get_deployment(
                app_name=app_name, deployment_id=deployment_id
            )
        except Exception as e:
            logger.warning(f"Error polling deployment {deployment_id}: {e}")
            time.sleep(interval_seconds)
            continue

        status = getattr(dep, "status", None)
        state = getattr(status, "state", None)
        message = getattr(status, "message", "") or ""
        logger.info(f"Deployment {deployment_id} state: {state} {message}".rstrip())

        if state == AppDeploymentState.SUCCEEDED:
            return True
        if state in (AppDeploymentState.FAILED, AppDeploymentState.CANCELLED):
            logger.error(
                f"Deployment {deployment_id} ended in state {state}: {message}"
            )
            return False
        time.sleep(interval_seconds)

    logger.error(
        f"Deployment {deployment_id} did not reach a terminal state within "
        f"{timeout_seconds}s"
    )
    return False


ENCRYPTION_SCOPE = "kasal"
# Distinct key name — the "kasal" scope is shared and also holds
# lakebase_pat / lakebase_server, so a generic "encryption_key" could collide.
ENCRYPTION_KEY_NAME = "kasal_encryption_key"


def ensure_encryption_key(client, app_name="kasal"):
    """Provision a stable Fernet ENCRYPTION_KEY in the app's secret scope (once).

    Generate-once, NEVER-overwrite: rotating this key would strand every
    already-encrypted secret. The scope is created if missing (idempotent), the
    key is written only if absent, and the app service principal is granted READ
    so the runtime can resolve it via the app.yaml `secret` resource binding.

    Best-effort: a failure here is logged but does not abort the deploy (the app
    still runs; secret persistence just won't be fixed until the key exists).
    """
    try:
        from databricks.sdk.errors import ResourceAlreadyExists
    except Exception:  # noqa: BLE001
        ResourceAlreadyExists = Exception  # type: ignore

    try:
        # 1. Ensure the scope exists (no-op if it already does).
        try:
            client.secrets.create_scope(scope=ENCRYPTION_SCOPE)
            logger.info(f"Created secret scope '{ENCRYPTION_SCOPE}'")
        except ResourceAlreadyExists:
            pass
        except Exception as e:  # noqa: BLE001 — scope may already exist under another error type
            logger.debug(f"create_scope('{ENCRYPTION_SCOPE}') non-fatal: {e}")

        # 2. Provision the key ONCE — never overwrite an existing one.
        existing = {s.key for s in client.secrets.list_secrets(scope=ENCRYPTION_SCOPE)}
        if ENCRYPTION_KEY_NAME in existing:
            logger.info(
                f"Reusing existing encryption key '{ENCRYPTION_SCOPE}/{ENCRYPTION_KEY_NAME}' "
                f"(not regenerated — preserves already-encrypted secrets)"
            )
        else:
            from cryptography.fernet import Fernet
            client.secrets.put_secret(
                scope=ENCRYPTION_SCOPE,
                key=ENCRYPTION_KEY_NAME,
                string_value=Fernet.generate_key().decode(),
            )
            logger.info(
                f"Provisioned a NEW encryption key '{ENCRYPTION_SCOPE}/{ENCRYPTION_KEY_NAME}'. "
                f"NOTE: any secrets encrypted with a prior random key must be re-entered once."
            )

        # 3. Grant the app service principal READ (belt-and-suspenders; the
        # app.yaml `secret` resource with permission READ is the primary grant).
        try:
            app = client.apps.get(name=app_name)
            sp = getattr(app, "service_principal_client_id", None)
            if sp:
                from databricks.sdk.service.workspace import AclPermission
                client.secrets.put_acl(
                    scope=ENCRYPTION_SCOPE, principal=sp, permission=AclPermission.READ)
                logger.info(f"Granted app SP {sp} READ on scope '{ENCRYPTION_SCOPE}'")
        except Exception as e:  # noqa: BLE001 — resource binding in app.yaml is the real grant
            logger.debug(f"put_acl for app SP non-fatal (app.yaml resource is primary): {e}")

    except Exception as e:  # noqa: BLE001 — must never abort the deploy
        logger.warning(
            f"Could not provision a stable encryption key (continuing deploy): {e}. "
            f"Encrypted secrets may not survive redeploys until this succeeds."
        )


def run_deployment(client, app_name, app_deployment):
    """Start a deployment and wait for it; True only if it SUCCEEDED.

    If another deployment is already in progress, wait for it and retry. The
    SDK waiter gives up after its timeout while a slow build is still running
    server-side, so fall back to polling instead of reporting a false failure.
    """
    deadline = time.time() + 1800  # give an in-flight deployment up to 30 min
    result_timeout = datetime.timedelta(minutes=45)
    while True:
        try:
            waiter = client.apps.deploy(app_name=app_name, app_deployment=app_deployment)
        except Exception as exc:
            if "active deployment in progress" in str(exc) and time.time() < deadline:
                logger.info("Another deployment is in progress — retrying in 20s...")
                time.sleep(20)
                continue
            logger.error(f"Deployment failed: {exc}")
            return False
        break

    deployment_id = getattr(getattr(waiter, "bind", None), "deployment_id", None)
    try:
        result = waiter.result(timeout=result_timeout)
    except TimeoutError as exc:
        logger.warning(f"Waiter timed out after {result_timeout}: {exc}. Polling...")
        if not deployment_id:
            logger.error("No deployment_id available to poll; treating as failure")
            return False
        return wait_for_deployment(client, app_name, deployment_id)
    except Exception as exc:
        logger.error(f"Deployment failed: {exc}")
        return False

    source = getattr(result, "git_source", None)
    commit = getattr(source, "resolved_commit", None)
    logger.info(
        f"Deployment {result.deployment_id} succeeded"
        + (f" at commit {commit}" if commit else "")
    )
    return True


def start_app(client, app_name):
    """Start the app's compute; an already running app counts as started."""
    url = None
    try:
        url = getattr(client.apps.start(app_name).result(), "url", None)
    except Exception as exc:
        if "ACTIVE state" not in str(exc):
            logger.error(f"Error starting app: {exc}")
            return False
    logger.info(f"App is running: {url or client.config.host}")
    return True


def _planned_client(app):
    """A stand-in client so validate_resources checks the app as it WILL be."""
    return SimpleNamespace(apps=SimpleNamespace(get=lambda name: app))


def plan_app(current, config):
    """Return (action, fields, planned App) for the config against the live app."""
    if current is None:
        return "create", list(config.app), App.from_dict(config.app)
    live = current.as_dict()
    fields = changed_fields(live, config.app)
    planned = {**live, **{key: config.app[key] for key in fields}}
    return ("update" if fields else "unchanged"), fields, App.from_dict(planned)


def apply_app(client, config, action, fields):
    """Create the app, or update ONLY the changed fields (an update mask)."""
    if action == "create":
        logger.info(f"Creating app {config.name}...")
        client.apps.create(app=App.from_dict(config.app)).result()
    elif action == "update":
        logger.info(f"Updating app {config.name}: {', '.join(fields)}")
        body = {"name": config.name, **{key: config.app[key] for key in fields}}
        client.apps.create_update(
            app_name=config.name, update_mask=",".join(fields), app=App.from_dict(body)
        ).result()
    else:
        logger.info("App configuration already up to date")


def deploy(client, config, ref, dry_run=False):
    """Create/update the app from the config and deploy the Git ref."""
    repo_url = config.app["git_repository"]["url"]
    for warning in check_ref_is_pushed(ref, repo_url, REPO_ROOT):
        logger.warning(warning)

    try:
        current = client.apps.get(name=config.name)
    except NotFound:
        current = None
    action, fields, planned = plan_app(current, config)

    # Validate the bindings before changing anything remote.
    bound_environment = validate_resources(
        _planned_client(planned), config.name, SRC_DIR / "app.yaml"
    )
    lakebase = plan_lakebase(
        client, planned, database_key(SRC_DIR / "app.yaml"), config.lakebase
    )
    git_source = GitSource(source_code_path=config.source_code_path, **{ref.kind: ref.value})
    logger.info(f"App {config.name}: {action}" + (f" ({', '.join(fields)})" if fields else ""))
    logger.info(f"Git: {repo_url} {ref.kind}={ref.value} path={config.source_code_path}")
    logger.info(f"Resources: {sorted(r.name for r in planned.resources or [])}")
    logger.info(f"User API scopes: {planned.user_api_scopes}")
    if lakebase:
        logger.info(describe(lakebase))
    if dry_run:
        logger.info("Dry run — no changes made")
        return True

    if lakebase:
        ensure_database(client, lakebase)  # the app's resource must point at it
    apply_app(client, config, action, fields)
    if lakebase:
        app_role = client.apps.get(name=config.name).service_principal_client_id
        grant_app_access(client, lakebase, app_role)
    # With a Lakebase resource the app persists its own keys at startup.
    # Without one (SQLite) the runtime reads kasal/kasal_encryption_key.
    if (
        "ENCRYPTION_KEY" not in bound_environment
        and "KASAL_LAKEBASE_RESOURCE" not in bound_environment
    ):
        ensure_encryption_key(client, config.name)

    logger.info("Deploying from Git...")
    if not run_deployment(client, config.name, AppDeployment(git_source=git_source)):
        return False
    return start_app(client, config.name)


def init_config(client, app_name):
    """Print an existing app's settings as a deploy config (YAML on stdout)."""
    app = client.apps.get(name=app_name)
    sys.stdout.write(
        "# Generated from the live app by `deploy.py --init-config`.\n"
        "# Real IDs: keep this file out of git (src/deploy.config.yaml is ignored).\n"
    )
    yaml.safe_dump(dump_app_config(app.as_dict()), sys.stdout, sort_keys=False)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Deploy Kasal to Databricks Apps from Git")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG,
                        help=f"Deploy config file (default: {DEFAULT_CONFIG.name})")
    parser.add_argument("--profile", help="Databricks CLI profile")
    parser.add_argument("--app-name", help="Override app.name from the config")
    ref = parser.add_mutually_exclusive_group()
    ref.add_argument("--branch", help="Git branch (default: the current local branch)")
    ref.add_argument("--tag", help="Git tag, e.g. a marketplace-v* tag")
    ref.add_argument("--commit", help="Git commit SHA")
    parser.add_argument("--dry-run", action="store_true",
                        help="Show what would change and be deployed; change nothing")
    parser.add_argument("--init-config", metavar="APP_NAME",
                        help="Print an existing app's settings as a config and exit")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        if args.init_config:
            init_config(WorkspaceClient(profile=args.profile), args.init_config)
            return 0
        if not args.config.exists():
            logger.error(
                f"{args.config} not found. Copy deploy.config.example.yaml, or run "
                "--init-config <existing-app> to generate one."
            )
            return 1
        config = load_deploy_config(
            args.config, SRC_DIR / "manifest.yaml", REPO_ROOT, os.environ, args.app_name
        )
        cli_refs = {"branch": args.branch, "tag": args.tag, "commit": args.commit}
        ref = resolve_git_ref(cli_refs, config, REPO_ROOT)
        client = WorkspaceClient(profile=args.profile)
        ok = deploy(client, config, ref, dry_run=args.dry_run)
    except ValueError as exc:
        logger.error(str(exc))
        return 1
    except subprocess.CalledProcessError as exc:
        logger.error(f"git {' '.join(exc.cmd[1:])} failed: {(exc.stderr or '').strip()}")
        return 1
    if args.dry_run:
        logger.info("Dry run completed")
    else:
        logger.info("Deployment completed successfully" if ok else "Deployment failed")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
