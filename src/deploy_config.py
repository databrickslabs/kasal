"""Deploy configuration for the Git-based Databricks App deploy (``deploy.py``).

The ``app:`` section of the config file is the Databricks Apps API shape, so
every resource type the API supports (sql_warehouse, serving_endpoint,
uc_securable, postgres, experiment, genie_space, secret, ...) works without
code here. Nothing installation-specific lives in this module: IDs, names and
the Git ref come from the config file, ``${VAR}`` expansion, or the local
checkout.
"""

import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yaml

from deploy_lakebase import lakebase_settings

# The App fields an update may change (the Apps ``AppUpdate`` fields). One
# list drives loading, diffing and ``--init-config``, so they cannot drift.
UPDATABLE_FIELDS = (
    "description",
    "compute_size",
    "compute_min_instances",
    "compute_max_instances",
    "git_repository",
    "resources",
    "user_api_scopes",
    "telemetry_export_destinations",
    "budget_policy_id",
    "usage_policy_id",
)
DEPLOY_FIELDS = ("source_code_path", "branch", "tag", "commit")
GIT_REFS = ("branch", "tag", "commit")
DEFAULT_SOURCE_CODE_PATH = "src"

# Write-only: the API accepts it on create but never returns it.
_WRITE_ONLY_GIT_FIELDS = ("caller_credential_id",)

# Public Git hosts whose Apps provider id is unambiguous. Anything else
# (GitHub Enterprise, self-hosted GitLab, ...) must set git_repository.provider.
_PROVIDERS = {
    "github.com": "gitHub",
    "gitlab.com": "gitLab",
    "bitbucket.org": "bitbucketCloud",
    "dev.azure.com": "azureDevOpsServices",
}

_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass
class DeployConfig:
    """The app definition plus where in Git to deploy it from."""

    app: dict
    deploy: dict = field(default_factory=dict)
    lakebase: dict = field(default_factory=lambda: lakebase_settings(None))

    @property
    def name(self) -> str:
        return self.app["name"]

    @property
    def source_code_path(self) -> str:
        return self.deploy.get("source_code_path", DEFAULT_SOURCE_CODE_PATH)


def expand_env(value: Any, environ) -> Any:
    """Replace ``${VAR}`` in every string; fail once, naming every unset var."""
    missing: set[str] = set()

    def _expand(item):
        if isinstance(item, str):

            def _sub(match):
                name = match.group(1)
                if name not in environ:
                    missing.add(name)
                    return match.group(0)
                return environ[name]

            return _ENV_REF.sub(_sub, item)
        if isinstance(item, dict):
            return {key: _expand(val) for key, val in item.items()}
        if isinstance(item, list):
            return [_expand(val) for val in item]
        return item

    expanded = _expand(value)
    if missing:
        raise ValueError(
            "Unset environment variables in the deploy config: "
            + ", ".join(sorted(missing))
        )
    return expanded


def manifest_scopes(manifest_path: Path) -> list[str]:
    """The user-authorization scopes ``src/manifest.yaml`` declares."""
    manifest = yaml.safe_load(manifest_path.read_text()) or {}
    return list(manifest.get("user_api_scopes") or [])


def git_repository_from_url(url: str) -> dict:
    """Build ``git_repository`` from a remote URL (https or scp-style ssh)."""
    scp = re.match(r"^[\w.-]+@([^:]+):(.+)$", url)
    if scp:
        url = f"https://{scp.group(1)}/{scp.group(2)}"
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = parsed.path.rstrip("/")
    if path.endswith(".git"):
        path = path[: -len(".git")]
    provider = _PROVIDERS.get(host)
    if not provider:
        raise ValueError(
            f"Cannot infer the Git provider for host '{host}'. Set "
            "app.git_repository.url and app.git_repository.provider in the config."
        )
    return {"url": f"https://{host}{path}", "provider": provider}


def _git(repo_root: Path, *args: str) -> str:
    git = shutil.which("git")
    if git is None:
        raise RuntimeError("git is not on PATH")
    result = subprocess.run(
        [git, *args], cwd=repo_root, capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


def load_deploy_config(
    path: Path, manifest_path: Path, repo_root: Path, environ, app_name=None
) -> DeployConfig:
    """Read, expand and complete a deploy config file."""
    raw = expand_env(yaml.safe_load(path.read_text()) or {}, environ)
    if not isinstance(raw, dict):
        raise ValueError(f"{path} must be a mapping with 'app', 'deploy' and 'lakebase' keys")
    unknown = set(raw) - {"app", "deploy", "lakebase"}
    if unknown:
        raise ValueError(f"Unknown top-level config keys: {sorted(unknown)}")
    app: dict[str, Any] = dict(raw.get("app") or {})
    deploy: dict[str, Any] = dict(raw.get("deploy") or {})

    bad = set(app) - set(UPDATABLE_FIELDS) - {"name"}
    if bad:
        raise ValueError(
            f"Unsupported app keys {sorted(bad)}; allowed: name, "
            + ", ".join(UPDATABLE_FIELDS)
        )
    bad = set(deploy) - set(DEPLOY_FIELDS)
    if bad:
        raise ValueError(f"Unsupported deploy keys {sorted(bad)}; allowed: {DEPLOY_FIELDS}")
    if sum(1 for ref in GIT_REFS if deploy.get(ref)) > 1:
        raise ValueError("Set at most one of deploy.branch, deploy.tag, deploy.commit")

    if app_name:
        app["name"] = app_name
    if not app.get("name"):
        raise ValueError("Set app.name in the config or pass --app-name")
    if "user_api_scopes" not in app:
        app["user_api_scopes"] = manifest_scopes(manifest_path)
    if "git_repository" not in app:
        app["git_repository"] = git_repository_from_url(
            _git(repo_root, "remote", "get-url", "origin")
        )
    return DeployConfig(app=app, deploy=deploy, lakebase=lakebase_settings(raw.get("lakebase")))


def _is_subset(desired, current) -> bool:
    """True when every value declared in ``desired`` matches ``current``.

    The live app carries server-populated fields the config never mentions
    (e.g. a resource's ``securable_kind``); those must not read as a change.
    """
    if isinstance(desired, dict):
        return isinstance(current, dict) and all(
            _is_subset(val, current.get(key)) for key, val in desired.items()
        )
    if isinstance(desired, list):
        return (
            isinstance(current, list)
            and len(desired) == len(current)
            and all(_is_subset(d, c) for d, c in zip(desired, current, strict=True))
        )
    return desired == current


def _field_matches(name: str, desired, current) -> bool:
    if name == "user_api_scopes":
        return set(desired or []) == set(current or [])
    if name == "resources":
        live = {item.get("name"): item for item in current or []}
        wanted = {item.get("name"): item for item in desired or []}
        return set(live) == set(wanted) and all(
            _is_subset(item, live[key]) for key, item in wanted.items()
        )
    if name == "git_repository" and isinstance(desired, dict):
        desired = {k: v for k, v in desired.items() if k not in _WRITE_ONLY_GIT_FIELDS}
    return _is_subset(desired, current)


def changed_fields(current: dict, desired: dict) -> list[str]:
    """Config-declared fields whose value differs from the live app.

    Fields absent from the config are never reported, so settings made in the
    Apps UI and not mentioned in the config are left alone.
    """
    return [
        name
        for name in UPDATABLE_FIELDS
        if name in desired and not _field_matches(name, desired[name], current.get(name))
    ]


def dump_app_config(app: dict) -> dict:
    """An existing app's updatable settings, as a ready-to-edit config."""
    app_section = {"name": app["name"]}
    app_section.update({k: app[k] for k in UPDATABLE_FIELDS if app.get(k) not in (None, [])})
    deploy = {"source_code_path": DEFAULT_SOURCE_CODE_PATH}
    source = (app.get("active_deployment") or {}).get("git_source") or app.get(
        "default_git_source"
    )
    if source and source.get("source_code_path"):
        deploy["source_code_path"] = source["source_code_path"]
    return {"app": app_section, "deploy": deploy}


@dataclass
class GitRef:
    kind: str  # branch | tag | commit
    value: str


def resolve_git_ref(cli_refs: dict, config: DeployConfig, repo_root: Path) -> GitRef:
    """Pick the ref to deploy: CLI flag > config > the current local branch."""
    for source in (cli_refs, config.deploy):
        chosen = [(kind, source[kind]) for kind in GIT_REFS if source.get(kind)]
        if len(chosen) > 1:
            raise ValueError("Pass at most one of --branch, --tag, --commit")
        if chosen:
            return GitRef(*chosen[0])
    branch = _git(repo_root, "rev-parse", "--abbrev-ref", "HEAD")
    if branch == "HEAD":
        raise ValueError(
            "Detached HEAD: pass --branch, --tag or --commit to choose what to deploy"
        )
    return GitRef("branch", branch)


def check_ref_is_pushed(ref: GitRef, repo_url: str, repo_root: Path) -> list[str]:
    """Warnings about what a Git deploy will NOT include. Never pushes."""
    warnings = []
    if _git(repo_root, "status", "--porcelain", "--untracked-files=no"):
        warnings.append("Uncommitted changes in the working tree are not deployed.")
    if ref.kind != "branch":
        return warnings
    try:
        remote = _git(repo_root, "ls-remote", repo_url, f"refs/heads/{ref.value}")
    except subprocess.CalledProcessError as exc:
        warnings.append(f"Could not check the remote branch: {exc.stderr.strip()}")
        return warnings
    if not remote:
        raise ValueError(
            f"Branch '{ref.value}' does not exist on {repo_url}. Push it first."
        )
    remote_sha = remote.split()[0]
    current = _git(repo_root, "rev-parse", "--abbrev-ref", "HEAD")
    local_sha = _git(repo_root, "rev-parse", "HEAD")
    if current == ref.value and local_sha != remote_sha:
        warnings.append(
            f"Deploying remote {ref.value}@{remote_sha[:8]}; local HEAD "
            f"{local_sha[:8]} is not pushed."
        )
    return warnings
