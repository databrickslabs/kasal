"""Resolve and enter the ACTIVE MLflow backend for judge/scorer operations.

Judges (MLflow scorers) used to be local-server-only. This lets them work on
whichever backend is actually configured:

* **Local MLflow server** (dev): the workspace's local server URL in
  Configuration → MLflow. Judges register on that server.
* **Databricks managed MLflow** (deployed): a workspace is configured. Judges
  register through ``databricks`` auth (the app SP), the same scoped
  credential (``mlflow.sp_auth``) the tracing + prompt-registry paths use, so they show up in the Databricks MLflow
  UI under the crew-traces experiment.

Split in two so the async DB/auth work happens on the event loop and only the
blocking MLflow calls run in a worker thread:

* :func:`resolve_mlflow_backend` (async) — decide local vs databricks, resolving
  auth + experiment name. Returns ``None`` when neither backend is available
  (callers then no-op / raise).
* :func:`mlflow_session` (sync context manager) — set the tracking URI and pin
  the experiment for the chosen backend, restoring both afterwards. Runs inside
  the ``asyncio.to_thread`` body.
"""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, Optional

logger = logging.getLogger(__name__)


@dataclass
class MLflowBackend:
    """The resolved MLflow backend for a judge operation.

    ``kind`` is ``"local"`` or ``"databricks"``. For local, ``uri`` is the
    server URL. For databricks, ``auth`` is the resolved auth context
    (``.workspace_url`` + ``.token``). ``experiment`` is the experiment to pin
    so scorers land where everything else looks for them.
    """

    kind: str
    experiment: str
    uri: Optional[str] = None
    auth: Optional[Any] = None
    #: Databricks SQL warehouse id. REQUIRED to READ traces from a UC-backed
    #: experiment (mlflow.search_traces / get_trace raise "Could not resolve a
    #: SQL warehouse ID" without it). Only the tracer set it before, so judge/eval
    #: reads 500'd. mlflow_session exports it as MLFLOW_TRACING_SQL_WAREHOUSE_ID.
    warehouse_id: Optional[str] = None


async def configured_experiment(session: Any, group_id: Optional[str]) -> str:
    """The experiment Configuration → MLflow resolves to for this workspace.

    The configured name, else the per-teamspace default — the one crew traces
    land in. Never a launch env var or an invented "kasal".
    """
    if not group_id:
        from src.services.mlflow import local

        return local.local_experiment_name(None, None)
    from src.services.mlflow.service import MLflowService

    return await MLflowService(
        session, group_id=group_id
    ).configured_crew_traces_experiment()


async def resolve_mlflow_backend(
    session: Any, group_context: Optional[Any]
) -> Optional[MLflowBackend]:
    """Pick the active MLflow backend, or ``None`` if neither is available.

    Local wins when a local server is configured (dev convenience); otherwise a
    configured Databricks workspace is used. Auth + experiment resolution for
    the Databricks path reuse :class:`MLflowService`.
    """
    # 1. Local server (dev): the workspace's local server in Configuration → MLflow.
    group_id = (
        getattr(group_context, "primary_group_id", None) if group_context else None
    )
    uri = None
    if group_id:
        from src.services.mlflow.service import MLflowService

        try:
            uri = await MLflowService(session, group_id=group_id).configured_local_uri()
        except Exception as exc:  # noqa: BLE001 — fall through to Databricks
            logger.debug("[judges] local MLflow server not resolved: %s", exc)
    if uri:
        from src.services.mlflow import local as _local

        # Same "fail soft" rule the tracing path applies (mlflow_setup): a
        # dev box with no server listening must fail in the 2 s TCP probe,
        # not in mlflow's ~4-minute retry storm — which parked one worker
        # thread per Optimize-dialog poll.
        if not await asyncio.to_thread(_local.is_reachable, uri):
            logger.info("[judges] no MLflow server at %s; judge operation skipped", uri)
            return None
        exp = await configured_experiment(session, group_id)
        return MLflowBackend(kind="local", experiment=exp, uri=uri)

    # 2. Databricks managed MLflow: a workspace is configured for this group.
    if not group_id:
        return None
    try:
        from src.services.mlflow.service import MLflowService

        svc = MLflowService(session, group_id=group_id)
        workspace_url = await svc._configured_workspace_url()
        if not workspace_url:
            return None
        auth = await svc._setup_mlflow_auth()
        if not auth:
            logger.warning(
                "[judges] Databricks configured but MLflow auth unavailable; "
                "judge operation skipped."
            )
            return None
        # Pin the SAME experiment tracing uses, so judges are visible alongside
        # the crew traces in the Databricks MLflow UI. Source of truth is the
        # configured experiment name (Configuration.tsx) — the one an admin
        # attaches to the app as an MLflow resource — NOT a hardcoded default.
        exp_path = await svc.configured_crew_traces_experiment()
        # Warehouse id is REQUIRED to READ traces from a UC-backed experiment;
        # without it search_traces/get_trace raise "Could not resolve a SQL
        # warehouse ID" and list_crew_evals 500s.
        _cat, _sch, warehouse_id = await svc._get_uc_trace_config()
        return MLflowBackend(
            kind="databricks",
            experiment=exp_path,
            auth=auth,
            warehouse_id=warehouse_id,
        )
    except Exception as exc:  # noqa: BLE001 — absence/auth failure is a no-op
        logger.debug(f"[judges] Could not resolve Databricks MLflow backend: {exc}")
        return None


@contextmanager
def mlflow_session(backend: MLflowBackend) -> Iterator[None]:
    """Set tracking URI + experiment for ``backend`` for one op, then restore.

    Blocking — run inside ``asyncio.to_thread``. For databricks it scopes the
    host + token to this call (``sp_auth.single_auth_env``; nothing is written
    to the process env), mirroring the tracing + prompt-registry auth.
    """
    import mlflow

    from src.services.mlflow.sp_auth import single_auth_env

    prev_uri = mlflow.get_tracking_uri()
    # On databricks, authenticate with the SP-derived bearer token as the SINGLE
    # method — otherwise the SDK errors "more than one authorization method
    # configured: oauth and pat" and MLflow falls back to legacy auth, so the
    # call is NOT made as the SP that holds the UC grant. backend.auth.token is
    # the SP's own bearer, derived in _setup_mlflow_auth; single_auth_env scopes
    # it to this context without touching os.environ.
    if backend.kind == "databricks":
        # Reading traces from a UC-backed experiment needs the SQL warehouse id
        # in the env; without it search_traces/get_trace raise "Could not resolve
        # a SQL warehouse ID" (list_crew_evals 500s every poll). Set it for the
        # window and restore after.
        # Every databricks backend is built with its auth (see above).
        if backend.auth is None:
            raise RuntimeError("databricks MLflow backend was built without auth")
        prev_wh = os.environ.get("MLFLOW_TRACING_SQL_WAREHOUSE_ID")
        if backend.warehouse_id:
            os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = str(backend.warehouse_id)
        with single_auth_env(host=backend.auth.workspace_url, token=backend.auth.token):
            mlflow.set_tracking_uri("databricks")
            try:
                mlflow.set_experiment(backend.experiment)
            except Exception as exp_err:  # noqa: BLE001
                logger.warning(
                    f"[judges] Could not pin experiment '{backend.experiment}': {exp_err}"
                )
            try:
                yield
            finally:
                mlflow.set_tracking_uri(prev_uri)
                if prev_wh is not None:
                    os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = prev_wh
                elif "MLFLOW_TRACING_SQL_WAREHOUSE_ID" in os.environ:
                    del os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"]
    else:
        # Every local backend is built with its server URL.
        if backend.uri is None:
            raise RuntimeError("local MLflow backend was built without a server URI")
        try:
            mlflow.set_tracking_uri(backend.uri)
            try:
                mlflow.set_experiment(backend.experiment)
            except Exception as exp_err:  # noqa: BLE001
                logger.warning(
                    f"[judges] Could not pin experiment '{backend.experiment}': {exp_err}"
                )
            yield
        finally:
            mlflow.set_tracking_uri(prev_uri)
