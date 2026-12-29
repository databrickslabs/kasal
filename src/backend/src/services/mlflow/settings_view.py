"""What Configuration → MLflow renders: the stored settings and every backend.

``MLflowService.get_settings`` answers with :func:`settings_payload`. The
BACKEND half is derived, never stored: Databricks when a workspace is
configured, else a local OSS server, else nothing. A stored preference could
only ever disagree with what is actually available.
"""

import asyncio
from typing import Dict, Optional, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.mlflow_repository import MLflowRepository
from src.services.mlflow import local
from src.utils.databricks_app import is_databricks_app


class _SettingsHost(Protocol):
    """What the settings view reads from ``MLflowService``."""

    @property
    def group_id(self) -> Optional[str]: ...

    @property
    def session(self) -> AsyncSession: ...

    @property
    def repo(self) -> MLflowRepository: ...

    async def is_enabled(self) -> bool: ...

    async def _teamspace_name(self) -> Optional[str]: ...

    async def _configured_workspace_url(self) -> Optional[str]: ...

    async def configured_crew_traces_experiment(self) -> str: ...

    async def configured_local_uri(self) -> Optional[str]: ...

    async def advanced_settings(self) -> Dict[str, int]: ...


async def _databricks_backend(host: _SettingsHost) -> Dict[str, object]:
    """The Databricks row: available when a workspace is configured."""
    workspace_url = await host._configured_workspace_url()
    databricks_available = bool(workspace_url)
    # Show the SAME experiment traces/judges/GEPA use — the -uc name on
    # Databricks — so what the admin attaches matches where traces land.
    databricks_experiment = (
        await host.configured_crew_traces_experiment() if databricks_available else None
    )
    return {
        "kind": "databricks",
        "available": databricks_available,
        "uri": workspace_url,
        # Reachability for Databricks is an auth question, not a socket one,
        # so it is deliberately not answered here.
        "reachable": None,
        "experiment": databricks_experiment,
        "url": f"{workspace_url}/ml/experiments" if databricks_available else None,
    }


async def _installation_resource_error(host: _SettingsHost) -> Optional[str]:
    """Inside Databricks Apps, why the installed resources are unusable (if so)."""
    if not is_databricks_app():
        return None
    from src.services.databricks.workspace.service import DatabricksService

    installed = await DatabricksService(
        host.session, group_id=host.group_id
    ).get_databricks_config()
    return installed.resource_error if installed else None


async def _local_backend(host: _SettingsHost, experiment: str) -> Dict[str, object]:
    """The local OSS server row: available when one is configured."""
    local_uri = await host.configured_local_uri()
    local_available = bool(local_uri)
    return {
        "kind": "local",
        "available": local_available,
        "uri": local_uri,
        "reachable": (
            await asyncio.to_thread(local.is_reachable, local_uri)
            if local_uri
            else None
        ),
        "experiment": experiment if local_available else None,
        "url": f"{local_uri}/#/experiments" if local_available else None,
    }


async def settings_payload(host: _SettingsHost) -> Dict[str, object]:
    """Everything the MLflow configuration section renders."""
    enabled = await host.is_enabled()
    evaluation_enabled = await host.repo.is_evaluation_enabled(group_id=host.group_id)
    experiment_name = await host.repo.get_experiment_name(group_id=host.group_id)
    teamspace = await host._teamspace_name()

    experiment = local.local_experiment_name(experiment_name, teamspace)

    # ALWAYS describe both Databricks and local, marking each `available` or
    # not, so the UI can render every backend as a row (available ones live,
    # unavailable ones greyed out) — the user sees the full picture rather
    # than only whatever happens to exist. Which one a run uses is unchanged
    # (see `backend` below); this list is purely informational.
    databricks_backend = await _databricks_backend(host)
    resource_error = await _installation_resource_error(host)
    local_backend = await _local_backend(host, experiment)
    available = [databricks_backend, local_backend]

    # The ACTIVE backend — resolution unchanged: Databricks wins when a
    # workspace is configured, else a local server, else none.
    if databricks_backend["available"]:
        backend = databricks_backend
    elif local_backend["available"]:
        backend = local_backend
    else:
        backend = {
            "kind": "none",
            "available": False,
            "uri": None,
            "reachable": None,
        }

    return {
        "installation_managed": is_databricks_app(),
        "resource_error": resource_error,
        "enabled": enabled,
        "evaluation_enabled": evaluation_enabled,
        "experiment_name": experiment_name,
        "evaluation_judge_model": await host.repo.get_evaluation_judge_model(
            group_id=host.group_id
        ),
        **await host.advanced_settings(),
        "local_tracking_uri": await host.repo.get_local_tracking_uri(
            group_id=host.group_id
        ),
        "backend": backend,
        "available": available,
    }
