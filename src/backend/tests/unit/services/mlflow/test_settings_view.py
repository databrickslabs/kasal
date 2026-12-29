"""The Configuration → MLflow payload: stored settings plus the derived backends."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.mlflow import settings_view


def _host(workspace_url=None, local_uri=None):
    repo = MagicMock()
    repo.is_evaluation_enabled = AsyncMock(return_value=True)
    repo.get_experiment_name = AsyncMock(return_value="my-exp")
    repo.get_evaluation_judge_model = AsyncMock(return_value="judge-a")
    repo.get_local_tracking_uri = AsyncMock(return_value=local_uri)
    return SimpleNamespace(
        group_id="grp",
        session=MagicMock(),
        repo=repo,
        is_enabled=AsyncMock(return_value=True),
        _teamspace_name=AsyncMock(return_value="Team"),
        _configured_workspace_url=AsyncMock(return_value=workspace_url),
        configured_crew_traces_experiment=AsyncMock(return_value="/Shared/my-exp-uc"),
        configured_local_uri=AsyncMock(return_value=local_uri),
        advanced_settings=AsyncMock(
            return_value={"evaluation_max_rows": 200, "optimization_judge_samples": 3}
        ),
    )


@pytest.fixture(autouse=True)
def _not_hosted():
    with patch.object(settings_view, "is_databricks_app", return_value=False):
        yield


class TestSettingsPayload:
    @pytest.mark.asyncio
    async def test_databricks_wins_when_a_workspace_is_configured(self):
        host = _host(
            workspace_url="https://example.com", local_uri="http://127.0.0.1:5000"
        )
        with patch.object(settings_view.local, "is_reachable", return_value=True):
            payload = await settings_view.settings_payload(host)

        backend = payload["backend"]
        assert backend["kind"] == "databricks"
        assert backend["experiment"] == "/Shared/my-exp-uc"
        assert backend["url"] == "https://example.com/ml/experiments"
        assert [b["kind"] for b in payload["available"]] == ["databricks", "local"]
        assert payload["available"][1]["reachable"] is True

    @pytest.mark.asyncio
    async def test_local_server_is_active_without_a_workspace(self):
        host = _host(local_uri="http://127.0.0.1:5000")
        with patch.object(settings_view.local, "is_reachable", return_value=False):
            payload = await settings_view.settings_payload(host)

        assert payload["backend"]["kind"] == "local"
        assert payload["backend"]["reachable"] is False
        assert payload["backend"]["url"] == "http://127.0.0.1:5000/#/experiments"
        assert payload["available"][0]["available"] is False
        host.configured_crew_traces_experiment.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_backend_and_the_stored_fields_pass_through(self):
        payload = await settings_view.settings_payload(_host())

        assert payload["backend"] == {
            "kind": "none",
            "available": False,
            "uri": None,
            "reachable": None,
        }
        assert payload["installation_managed"] is False
        assert payload["resource_error"] is None
        assert payload["enabled"] is True
        assert payload["evaluation_enabled"] is True
        assert payload["experiment_name"] == "my-exp"
        assert payload["evaluation_judge_model"] == "judge-a"
        assert payload["evaluation_max_rows"] == 200
        assert payload["optimization_judge_samples"] == 3

    @pytest.mark.asyncio
    async def test_inside_apps_the_installation_resource_error_is_reported(self):
        installed = SimpleNamespace(resource_error="volume not granted")
        service = MagicMock()
        service.return_value.get_databricks_config = AsyncMock(return_value=installed)
        with (
            patch.object(settings_view, "is_databricks_app", return_value=True),
            patch(
                "src.services.databricks.workspace.service.DatabricksService", service
            ),
        ):
            payload = await settings_view.settings_payload(_host())

        assert payload["installation_managed"] is True
        assert payload["resource_error"] == "volume not granted"
