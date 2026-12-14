"""Tests for src/deploy_config.py — the Git deploy's config, diff and ref logic."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "src")
)

import deploy_config
from databricks.sdk.service.apps import App
from deploy_config import (
    DeployConfig,
    GitRef,
    changed_fields,
    check_ref_is_pushed,
    dump_app_config,
    expand_env,
    git_repository_from_url,
    load_deploy_config,
    manifest_scopes,
    resolve_git_ref,
)

# <repo>/src: parents[4] of <repo>/src/backend/tests/unit/<file>.
SRC = Path(__file__).resolve().parents[4] / "src"
MANIFEST = SRC / "manifest.yaml"
EXAMPLE = SRC / "deploy.config.example.yaml"
ORIGIN = "https://github.com/example-org/kasal.git"

EXAMPLE_ENV = {
    "KASAL_WAREHOUSE_ID": "wh123",
    "KASAL_MODEL_ENDPOINT": "my-endpoint",
    "KASAL_VOLUME": "cat.sch.vol",
    "KASAL_LAKEBASE_PROJECT": "proj",
    "KASAL_LAKEBASE_BRANCH": "production",
    "KASAL_LAKEBASE_DATABASE": "databricks_postgres",
}


@pytest.fixture
def fake_git(monkeypatch):
    """Answer git commands from a dict keyed by the argument tuple."""
    answers = {("remote", "get-url", "origin"): ORIGIN}

    def _git(repo_root, *args):
        if args not in answers:
            raise AssertionError(f"unexpected git call: {args}")
        value = answers[args]
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(deploy_config, "_git", _git)
    return answers


def _load(tmp_path, body, environ=None, app_name=None):
    path = tmp_path / "deploy.config.yaml"
    path.write_text(yaml.safe_dump(body))
    return load_deploy_config(path, MANIFEST, tmp_path, environ or {}, app_name)


# --- scopes -----------------------------------------------------------------


def test_manifest_scopes_are_the_default(tmp_path, fake_git):
    config = _load(tmp_path, {"app": {"name": "kasal"}})
    assert config.app["user_api_scopes"] == manifest_scopes(MANIFEST)


def test_config_scopes_override_the_manifest(tmp_path, fake_git):
    config = _load(tmp_path, {"app": {"name": "kasal", "user_api_scopes": ["sql"]}})
    assert config.app["user_api_scopes"] == ["sql"]


def test_manifest_scopes_use_current_umbrella_ids():
    """The deploy now reads its scopes from the manifest, so the manifest
    carries the assertions the old hardcoded list had."""
    scopes = manifest_scopes(MANIFEST)
    assert "postgres" in scopes
    assert "ai-gateway" in scopes
    # Requested on the consent screen alongside the umbrella scopes.
    assert {"sql:restricted-query", "ai-functions", "sandbox"} <= set(scopes)
    assert "catalog.volumes" not in scopes
    legacy = {
        "sql.warehouses",
        "vectorsearch.vector-search-endpoints",
        "serving.serving-endpoints",
        "dashboards.genie",
        "files.files",
        "serving.serving-endpoints-data-plane",
    }
    assert not legacy & set(scopes)


# --- loading ----------------------------------------------------------------


def test_env_vars_are_expanded_everywhere():
    raw = {"a": "${X}-1", "b": [{"c": "${Y}"}], "d": 3}
    assert expand_env(raw, {"X": "x", "Y": "y"}) == {"a": "x-1", "b": [{"c": "y"}], "d": 3}


def test_every_unset_env_var_is_named_at_once():
    with pytest.raises(ValueError, match="A, B"):
        expand_env({"x": "${B}", "y": ["${A}"]}, {})


@pytest.mark.parametrize(
    "body, message",
    [
        ({"app": {"name": "k", "url": "x"}}, "Unsupported app keys"),
        ({"app": {"name": "k"}, "deploy": {"mode": "x"}}, "Unsupported deploy keys"),
        ({"app": {"name": "k"}, "deploy": {"branch": "a", "tag": "b"}}, "at most one"),
        ({"app": {}}, "app.name"),
        ({"app": {"name": "k"}, "extra": 1}, "Unknown top-level"),
        ({"app": {"name": "k"}, "lakebase": {"create": True}}, "Unsupported lakebase keys"),
    ],
)
def test_invalid_configs_are_rejected(tmp_path, fake_git, body, message):
    with pytest.raises(ValueError, match=message):
        _load(tmp_path, body)


def test_app_name_flag_overrides_the_config(tmp_path, fake_git):
    config = _load(tmp_path, {"app": {"name": "kasal"}}, app_name="kasal-test")
    assert config.name == "kasal-test"


def test_git_repository_defaults_to_the_origin_remote(tmp_path, fake_git):
    config = _load(tmp_path, {"app": {"name": "kasal"}})
    assert config.app["git_repository"] == {
        "url": "https://github.com/example-org/kasal",
        "provider": "gitHub",
    }
    assert config.source_code_path == "src"


def test_configured_git_repository_is_not_replaced(tmp_path):
    repo = {"url": "https://example.com/org/repo", "provider": "gitLab"}
    config = _load(tmp_path, {"app": {"name": "k", "git_repository": repo}})
    assert config.app["git_repository"] == repo


@pytest.mark.parametrize(
    "url",
    ["git@github.com:example-org/kasal.git", "https://github.com/example-org/kasal/"],
)
def test_git_urls_are_normalized_to_https(url):
    assert git_repository_from_url(url)["url"] == "https://github.com/example-org/kasal"


def test_unknown_git_host_asks_for_an_explicit_provider():
    with pytest.raises(ValueError, match="provider"):
        git_repository_from_url("https://git.example.com/org/repo")


def test_example_config_loads_and_binds_the_app_yaml_keys(tmp_path, fake_git):
    """The shipped template must parse, expand, round-trip through the SDK and
    name every resource src/app.yaml binds."""
    config = load_deploy_config(EXAMPLE, MANIFEST, tmp_path, EXAMPLE_ENV)
    app = App.from_dict(config.app)
    assert app.as_dict()["resources"] == config.app["resources"]

    assert config.lakebase == {
        "create_database": False,
        "grant_app_access": True,
        "app_superuser": False,
        "shared": False,
    }

    env = yaml.safe_load((SRC / "app.yaml").read_text())["env"]
    bound = {row["valueFrom"] for row in env if "valueFrom" in row}
    assert bound <= {item["name"] for item in config.app["resources"]}


# --- diffing ----------------------------------------------------------------

LIVE = {
    "name": "kasal",
    "compute_size": "MEDIUM",
    "user_api_scopes": ["sql", "genie"],
    "git_repository": {"url": "https://example.com/o/r", "provider": "gitHub"},
    "resources": [
        {
            "name": "volume",
            "description": "set by the server",
            "uc_securable": {
                "securable_full_name": "c.s.v",
                "securable_type": "VOLUME",
                "permission": "WRITE_VOLUME",
                "securable_kind": "TABLE_VOLUME",
            },
        },
        {"name": "sql-warehouse", "sql_warehouse": {"id": "w", "permission": "CAN_USE"}},
    ],
    "url": "https://example.com/app",
}


def test_matching_config_reports_no_change():
    desired = {
        "name": "kasal",
        "compute_size": "MEDIUM",
        "user_api_scopes": ["genie", "sql"],  # order does not matter
        "git_repository": {
            "url": "https://example.com/o/r",
            "provider": "gitHub",
            "caller_credential_id": 7,  # write-only, never returned
        },
        "resources": [  # order and server-only fields do not matter
            {"name": "sql-warehouse", "sql_warehouse": {"id": "w", "permission": "CAN_USE"}},
            {
                "name": "volume",
                "uc_securable": {
                    "securable_full_name": "c.s.v",
                    "securable_type": "VOLUME",
                    "permission": "WRITE_VOLUME",
                },
            },
        ],
    }
    assert changed_fields(LIVE, desired) == []


def test_only_declared_differing_fields_are_reported():
    desired = {"name": "kasal", "compute_size": "LARGE", "user_api_scopes": ["sql"]}
    assert changed_fields(LIVE, desired) == ["compute_size", "user_api_scopes"]


def test_dropping_a_resource_is_a_change():
    desired = {"resources": [LIVE["resources"][1]]}
    assert changed_fields(LIVE, desired) == ["resources"]


def test_changing_a_resource_permission_is_a_change():
    volume = yaml.safe_load(yaml.safe_dump(LIVE["resources"][0]))
    volume["uc_securable"]["permission"] = "READ_VOLUME"
    desired = {"resources": [volume, LIVE["resources"][1]]}
    assert changed_fields(LIVE, desired) == ["resources"]


def test_dump_emits_only_updatable_fields_and_round_trips(tmp_path, fake_git):
    live = {
        **LIVE,
        "active_deployment": {"git_source": {"branch": "main", "source_code_path": "app"}},
    }
    dumped = dump_app_config(live)
    assert "url" not in dumped["app"]
    assert dumped["deploy"] == {"source_code_path": "app"}

    config = _load(tmp_path, dumped)
    assert changed_fields(live, config.app) == []


# --- git refs ---------------------------------------------------------------


def test_cli_ref_beats_config_and_branch(tmp_path, fake_git):
    config = DeployConfig(app={"name": "k"}, deploy={"branch": "main"})
    ref = resolve_git_ref({"tag": "v1", "branch": None}, config, tmp_path)
    assert ref == GitRef("tag", "v1")


def test_config_ref_beats_the_current_branch(tmp_path, fake_git):
    config = DeployConfig(app={"name": "k"}, deploy={"commit": "abc"})
    assert resolve_git_ref({}, config, tmp_path) == GitRef("commit", "abc")


def test_current_branch_is_the_default(tmp_path, fake_git):
    fake_git[("rev-parse", "--abbrev-ref", "HEAD")] = "feature/x"
    ref = resolve_git_ref({}, DeployConfig(app={"name": "k"}), tmp_path)
    assert ref == GitRef("branch", "feature/x")


def test_detached_head_needs_an_explicit_ref(tmp_path, fake_git):
    fake_git[("rev-parse", "--abbrev-ref", "HEAD")] = "HEAD"
    with pytest.raises(ValueError, match="Detached HEAD"):
        resolve_git_ref({}, DeployConfig(app={"name": "k"}), tmp_path)


def _push_state(fake_git, *, dirty="", remote="b" * 40, local="b" * 40):
    fake_git[("status", "--porcelain", "--untracked-files=no")] = dirty
    fake_git[("ls-remote", ORIGIN, "refs/heads/main")] = (
        f"{remote}\trefs/heads/main" if remote else ""
    )
    fake_git[("rev-parse", "--abbrev-ref", "HEAD")] = "main"
    fake_git[("rev-parse", "HEAD")] = local


def test_pushed_clean_branch_has_no_warnings(tmp_path, fake_git):
    _push_state(fake_git)
    assert check_ref_is_pushed(GitRef("branch", "main"), ORIGIN, tmp_path) == []


def test_unpushed_commits_and_dirty_tree_warn(tmp_path, fake_git):
    _push_state(fake_git, dirty=" M src/x.py", local="a" * 40)
    warnings = check_ref_is_pushed(GitRef("branch", "main"), ORIGIN, tmp_path)
    assert any("Uncommitted" in w for w in warnings)
    assert any("not pushed" in w for w in warnings)


def test_branch_missing_on_the_remote_is_an_error(tmp_path, fake_git):
    _push_state(fake_git, remote="")
    with pytest.raises(ValueError, match="Push it first"):
        check_ref_is_pushed(GitRef("branch", "main"), ORIGIN, tmp_path)


def test_unreachable_remote_only_warns(tmp_path, fake_git):
    _push_state(fake_git)
    fake_git[("ls-remote", ORIGIN, "refs/heads/main")] = subprocess.CalledProcessError(
        128, "git", stderr="no access"
    )
    warnings = check_ref_is_pushed(GitRef("branch", "main"), ORIGIN, tmp_path)
    assert warnings == ["Could not check the remote branch: no access"]


def test_tags_skip_the_remote_branch_check(tmp_path, fake_git):
    _push_state(fake_git)
    assert check_ref_is_pushed(GitRef("tag", "v1"), ORIGIN, tmp_path) == []


def test_lakebase_section_is_optional_and_overridable(tmp_path, fake_git):
    assert _load(tmp_path, {"app": {"name": "k"}}).lakebase == {
        "create_database": False,
        "grant_app_access": True,
        "app_superuser": False,
        "shared": False,
    }
    body = {"app": {"name": "k"}, "lakebase": {"create_database": True}}
    assert _load(tmp_path, body).lakebase["create_database"] is True
