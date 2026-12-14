"""Tests for src/deploy.py — create/update the app, then deploy it from Git."""

import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "src")
)

import deploy
from databricks.sdk.errors import NotFound
from databricks.sdk.service.apps import App
from deploy_config import DeployConfig, GitRef

RESOURCES = [
    {"name": "sql-warehouse", "sql_warehouse": {"id": "w", "permission": "CAN_USE"}},
    {
        "name": "serving-endpoint",
        "serving_endpoint": {"name": "ep", "permission": "CAN_QUERY"},
    },
    {
        "name": "volume",
        "uc_securable": {
            "securable_full_name": "c.s.v",
            "securable_type": "VOLUME",
            "permission": "WRITE_VOLUME",
        },
    },
    {
        "name": "postgres",
        "postgres": {
            "branch": "projects/p/branches/b",
            "database": "projects/p/branches/b/databases/d",
            "permission": "CAN_CONNECT_AND_CREATE",
        },
    },
]
APP = {
    "name": "kasal",
    "compute_size": "MEDIUM",
    "git_repository": {"url": "https://example.com/o/r", "provider": "gitHub"},
    "resources": RESOURCES,
    "user_api_scopes": ["sql", "genie"],
}
REF = GitRef("branch", "main")


def _config(**overrides):
    return DeployConfig(app={**APP, **overrides}, deploy={"source_code_path": "src"})


def _client(live=None):
    client = MagicMock()
    if live is None:
        client.apps.get.side_effect = NotFound("missing")
    else:
        client.apps.get.return_value = App.from_dict(live)
    deployment = MagicMock(deployment_id="d1")
    deployment.git_source.resolved_commit = "c" * 40
    client.apps.deploy.return_value.result.return_value = deployment
    return client


@pytest.fixture(autouse=True)
def _no_git():
    with patch.object(deploy, "check_ref_is_pushed", return_value=[]):
        yield


@pytest.fixture(autouse=True)
def lakebase():
    """Lakebase preparation is covered in test_deploy_lakebase.py; here it is
    stubbed so the flow tests stay about the app and the deployment."""
    with (
        patch.object(deploy, "plan_lakebase", return_value=None) as plan,
        patch.object(deploy, "ensure_database") as ensure,
        patch.object(deploy, "grant_app_access") as grant,
        patch.object(deploy, "describe", return_value="Lakebase: planned"),
    ):
        yield SimpleNamespace(plan=plan, ensure=ensure, grant=grant)


def _deployed_source(client):
    app_deployment = client.apps.deploy.call_args.kwargs["app_deployment"]
    return app_deployment.git_source.as_dict()


def test_missing_app_is_created_then_deployed_from_git():
    client = _client(live=None)
    assert deploy.deploy(client, _config(), REF) is True

    created = client.apps.create.call_args.kwargs["app"]
    assert created.git_repository.url == "https://example.com/o/r"
    assert [r.name for r in created.resources] == [r["name"] for r in RESOURCES]
    client.apps.create_update.assert_not_called()
    assert _deployed_source(client) == {"branch": "main", "source_code_path": "src"}
    client.apps.start.assert_called_once_with("kasal")


def test_existing_app_updates_only_the_changed_fields():
    client = _client(live=APP)
    deploy.deploy(client, _config(compute_size="LARGE"), REF)

    kwargs = client.apps.create_update.call_args.kwargs
    assert kwargs["update_mask"] == "compute_size"
    assert kwargs["app"].as_dict() == {"name": "kasal", "compute_size": "LARGE"}
    client.apps.create.assert_not_called()


def test_up_to_date_app_is_not_touched_but_still_deploys():
    client = _client(live=APP)
    deploy.deploy(client, _config(), REF)

    client.apps.create.assert_not_called()
    client.apps.create_update.assert_not_called()
    client.apps.deploy.assert_called_once()


def test_tag_and_commit_refs_reach_the_git_source():
    client = _client(live=APP)
    deploy.deploy(client, _config(), GitRef("tag", "marketplace-v2.0.0"))
    assert _deployed_source(client) == {
        "tag": "marketplace-v2.0.0",
        "source_code_path": "src",
    }


def test_dry_run_changes_nothing():
    client = _client(live=None)
    assert deploy.deploy(client, _config(), REF, dry_run=True) is True
    for call in ("create", "create_update", "deploy", "start"):
        getattr(client.apps, call).assert_not_called()


def test_missing_binding_fails_before_any_remote_change():
    client = _client(live=None)
    resources = [r for r in RESOURCES if r["name"] != "serving-endpoint"]
    with pytest.raises(ValueError, match="serving-endpoint"):
        deploy.deploy(client, _config(resources=resources), REF)
    client.apps.create.assert_not_called()
    client.apps.deploy.assert_not_called()


def test_validation_sees_the_planned_resources_not_the_live_ones():
    """A config that adds the missing binding must pass validation even though
    the live app does not have it yet."""
    live = {**APP, "resources": RESOURCES[:1]}
    client = _client(live=live)
    assert deploy.deploy(client, _config(), REF) is True
    assert client.apps.create_update.call_args.kwargs["update_mask"] == "resources"


def test_encryption_key_only_without_lakebase():
    with patch.object(deploy, "ensure_encryption_key") as ensure:
        deploy.deploy(_client(live=APP), _config(), REF)
        ensure.assert_not_called()

        sqlite = [r for r in RESOURCES if r["name"] != "postgres"]
        deploy.deploy(_client(live={**APP, "resources": sqlite}), _config(resources=sqlite), REF)
        ensure.assert_called_once()


def test_deploy_retries_while_another_deployment_runs():
    client = _client(live=APP)
    busy = Exception("Cannot deploy: active deployment in progress")
    client.apps.deploy.side_effect = [busy, client.apps.deploy.return_value]
    with patch.object(deploy.time, "sleep") as sleep:
        assert deploy.run_deployment(client, "kasal", MagicMock()) is True
    sleep.assert_called_once_with(20)
    assert client.apps.deploy.call_count == 2


def test_failed_deployment_reports_failure_and_does_not_start():
    client = _client(live=APP)
    client.apps.deploy.return_value.result.side_effect = RuntimeError("FAILED")
    assert deploy.deploy(client, _config(), REF) is False
    client.apps.start.assert_not_called()


def test_waiter_timeout_falls_back_to_polling():
    client = _client(live=APP)
    client.apps.deploy.return_value.bind.deployment_id = "d1"
    client.apps.deploy.return_value.result.side_effect = TimeoutError("20m")
    with patch.object(deploy, "wait_for_deployment", return_value=True) as poll:
        assert deploy.run_deployment(client, "kasal", MagicMock()) is True
    poll.assert_called_once_with(client, "kasal", "d1")


def test_already_running_app_counts_as_started():
    client = _client(live=APP)
    client.apps.start.side_effect = Exception("compute is in ACTIVE state")
    assert deploy.start_app(client, "kasal") is True


def test_init_config_prints_a_loadable_config(capsys):
    client = _client(live={**APP, "url": "https://example.com/app"})
    deploy.init_config(client, "kasal")
    out = capsys.readouterr().out
    assert "url: https://example.com/app" not in out
    assert "compute_size: MEDIUM" in out


def test_main_reports_a_missing_config(tmp_path):
    with patch.object(deploy, "WorkspaceClient"):
        assert deploy.main(["--config", str(tmp_path / "nope.yaml")]) == 1


def test_lakebase_database_is_ensured_before_the_app_and_granted_after(lakebase):
    """The app's resource must point at an existing database, and the grant
    needs the app's service principal — so: database, app, grant, deploy."""
    order = []
    plan = SimpleNamespace(database="projects/p/branches/b/databases/d")
    lakebase.plan.return_value = plan
    lakebase.ensure.side_effect = lambda *a: order.append("database")
    lakebase.grant.side_effect = lambda *a: order.append("grant")
    client = _client(live=None)
    client.apps.create.side_effect = lambda **kw: order.append("app") or MagicMock()
    client.apps.get.side_effect = [NotFound("missing"), App(name="kasal", service_principal_client_id="sp-1")]
    client.apps.deploy.side_effect = lambda **kw: order.append("deploy") or MagicMock()

    deploy.deploy(client, _config(), REF)

    assert order == ["database", "app", "grant", "deploy"]
    lakebase.grant.assert_called_once_with(client, plan, "sp-1")


def test_dry_run_plans_lakebase_but_changes_nothing(lakebase):
    lakebase.plan.return_value = SimpleNamespace(database="x")
    deploy.deploy(_client(live=APP), _config(), REF, dry_run=True)
    lakebase.plan.assert_called_once()
    lakebase.ensure.assert_not_called()
    lakebase.grant.assert_not_called()
