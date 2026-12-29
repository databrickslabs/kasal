"""Centralized MLflow subprocess setup for Kasal executors.

This module consolidates all MLflow initialization logic that was previously
inline in the crew executor (~450 lines) into a single reusable function.
Both crew and flow executors call ``configure_mlflow_in_subprocess()`` to get
consistent MLflow tracing setup including:

- Databricks authentication (SPN-only)
- Tracking URI and experiment configuration
- Tracing destination and autolog enablement
- Async logging configuration
- LiteLLM ``tracked_completion`` monkey-patch for span instrumentation
"""

from __future__ import annotations

import asyncio
import logging
import os
import traceback
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    NamedTuple,
    Optional,
    Protocol,
    Tuple,
)

from src.config.settings import settings
from src.services.mlflow.session import trace_run_name
from src.services.mlflow.trace_storage import log_trace_storage, select_experiment
from src.services.mlflow.uc_trace_location import (
    KASAL_TRACE_TABLE_PREFIX as KASAL_TRACE_TABLE_PREFIX,
)
from src.services.mlflow.uc_trace_location import (
    KASAL_UC_EXPERIMENT_SUFFIX as KASAL_UC_EXPERIMENT_SUFFIX,
)
from src.services.mlflow.uc_trace_location import (
    _build_uc_trace_location as _build_uc_trace_location,
)
from src.services.mlflow.uc_trace_location import (
    candidate_experiment_names,
    route_to_uc_experiment,
)
from src.services.mlflow.uc_trace_location import (
    uc_experiment_name as uc_experiment_name,
)
from src.utils.databricks_app import DatabricksAppInstallation, is_databricks_app

if TYPE_CHECKING:
    from mlflow.entities.trace_location import UnityCatalog
    from sqlalchemy.ext.asyncio import AsyncSession


logger = logging.getLogger(__name__)


@dataclass
class MlflowSetupResult:
    """Result of MLflow subprocess configuration."""

    enabled: bool  # MLflow was enabled in workspace config
    tracing_ready: bool  # Tracing fully initialized
    experiment_name: Optional[str] = None
    experiment_id: Optional[str] = None
    auth_method: Optional[str] = None  # "pat", "spn", "default"
    error: Optional[str] = None
    session_id: Optional[str] = None
    otel_exporter_active: bool = False  # OTel MLflow exporter handles trace creation
    uc_trace_storage: bool = (
        False  # UC Delta-table trace storage active (native autolog path)
    )


async def _teamspace_name(session: Any, group_id: Optional[str]) -> Optional[str]:
    """The group's display name, which the default experiment is named after.

    Resolved on the session that already read the enable flag, so the local
    branch costs no extra round trip on the spawn→kickoff critical path.
    """
    if not group_id:
        return None
    try:
        from src.services.groups.groups import GroupService

        # Groups are GroupService's domain.
        name = await GroupService(session).get_group_name(group_id)
        # Fall back to the id when no row names the group — see the matching
        # comment in MLflowService._teamspace_name.
        return name or group_id
    except Exception:  # noqa: BLE001 — a name must never fail a run
        return group_id


def _local_slug(teamspace: Optional[str]) -> str:
    """The per-teamspace experiment name, shared with the local backend."""
    from src.services.mlflow.local import experiment_slug

    return experiment_slug(teamspace)


def _databricks_configured() -> bool:
    """Whether this process has Databricks credentials to trace with.

    Deliberately the same env vars the SPN path below checks, so "we took the
    local branch" can never mean "we skipped a Databricks setup that would have
    worked". A host with no credential alongside it is not a usable backend.
    """
    host = os.environ.get("DATABRICKS_HOST", "")
    if not host:
        return False
    return bool(
        os.environ.get("DATABRICKS_CLIENT_ID")
        or os.environ.get("DATABRICKS_TOKEN")
        or os.environ.get("DATABRICKS_API_KEY")
        or settings.KASAL_LOCAL_PROFILE
    )


async def _configured_local_target(
    group_id: Optional[str],
) -> Optional[Tuple[str, str]]:
    """``(server, experiment)`` from Configuration → MLflow, or None.

    None when no local server is set, when a Databricks workspace is configured
    (it wins) or inside Databricks Apps (never a local server there). The
    experiment is the CONFIGURED one — runs used to ignore it and always trace
    to the per-teamspace default."""
    if not group_id or _databricks_configured() or is_databricks_app():
        return None
    from src.db.session import routed_scoped_session
    from src.repositories.mlflow_repository import MLflowRepository
    from src.services.mlflow import local as _local

    async with routed_scoped_session() as session:
        repo = MLflowRepository(session)
        uri = _local.local_tracking_uri(
            await repo.get_local_tracking_uri(group_id=group_id)
        )
        if not uri:
            return None
        experiment = _local.local_experiment_name(
            await repo.get_experiment_name(group_id=group_id),
            await _teamspace_name(session, group_id),
        )
    return uri, experiment


def _setup_local_mlflow(
    *,
    uri: str,
    experiment: str,
    execution_id: str,
    group_id: Optional[str],
    alog: Any,
) -> "MlflowSetupResult":
    """Point tracing at a local OSS MLflow server.

    Much shorter than the Databricks path because almost everything there is
    authentication and Unity Catalog trace storage, neither of which exists
    here: set the tracking URI, bind an experiment, done. The default tracing
    destination is the active experiment on the tracking server, so no explicit
    destination is set — pinning one is what the Databricks branch needs to
    reach UC tables.

    Never raises. An unreachable server or a failed import disables tracing for
    this run and leaves the crew to execute normally.
    """
    from src.services.mlflow import local as _local

    if not _local.is_reachable(uri):
        alog.info(
            "[SUBPROCESS] No MLflow server at %s; continuing without tracing", uri
        )
        return MlflowSetupResult(
            enabled=True, tracing_ready=False, error=f"no MLflow server at {uri}"
        )

    try:
        import mlflow

        mlflow.set_tracking_uri(uri)
        name = experiment
        experiment_id = _local.ensure_experiment(uri, name)
        mlflow.set_experiment(experiment_id=experiment_id)
        alog.info(
            "[SUBPROCESS] MLflow tracing to local server %s, experiment %s (ID: %s)",
            uri,
            name,
            experiment_id,
        )
        return MlflowSetupResult(
            enabled=True,
            tracing_ready=True,
            experiment_name=name,
            experiment_id=experiment_id,
            auth_method="local",
        )
    except Exception as exc:  # noqa: BLE001 — tracing must never fail a run
        alog.warning("[SUBPROCESS] Local MLflow setup failed: %s", exc)
        return MlflowSetupResult(enabled=True, tracing_ready=False, error=str(exc))


async def configure_mlflow_in_subprocess(
    db_config: Any,
    job_id: str,
    execution_id: str,
    group_id: Optional[str],
    group_context: Any = None,
    async_logger: Optional[logging.Logger] = None,
) -> MlflowSetupResult:
    """Configure MLflow tracing inside a subprocess (crew or flow).

    Safe to call from any subprocess, and **fault-tolerant**: a failing step
    never raises; the caller inspects ``result.error`` / ``result.tracing_ready``.
    Every step's failure handling lives here; the numbered step helpers only do
    the work. ``db_config`` is the Databricks config row (legacy
    ``mlflow_enabled`` fallback); ``group_context`` seeds UserContext;
    ``async_logger`` is routed to the subprocess log file.
    """
    alog = async_logger or logging.getLogger("crew")

    # -------------------------------------------------------
    # 1. Check if MLflow is enabled for this workspace
    # -------------------------------------------------------
    # The flag moved off the Databricks config row onto its own table, because
    # reading it from there meant a workspace with no Databricks configuration
    # could never enable MLflow at all. `db_config` is still consulted as a
    # FALLBACK — EITHER source enabling it is enough, deliberately: a database
    # that has not run the migration yet has no row in the new table, and the
    # old column is still populated (the migration copies rather than moves).
    try:
        legacy_enabled = bool(getattr(db_config, "mlflow_enabled", False))
    except Exception:  # noqa: BLE001
        legacy_enabled = False

    # Only consult the database when the legacy flag has NOT already said yes:
    # this runs on the subprocess spawn→kickoff critical path (PERF-036).
    enabled_for_workspace = legacy_enabled
    teamspace_name: Optional[str] = None
    if not legacy_enabled or is_databricks_app():
        try:
            from src.db.session import routed_scoped_session

            async with routed_scoped_session() as session:
                enabled_for_workspace, teamspace_name = await _workspace_settings(
                    session, group_id
                )
        except Exception as exc:  # noqa: BLE001 — tracing must never fail a run
            if is_databricks_app():
                enabled_for_workspace = False
            alog.warning(
                "[SUBPROCESS] Could not read MLflow settings (%s); "
                "using the Databricks config flag",
                exc,
            )

    alog.info(f"[SUBPROCESS] MLflow enabled_for_workspace={enabled_for_workspace}")

    if not enabled_for_workspace:
        alog.info(
            "[SUBPROCESS] MLflow is disabled for this workspace; skipping configuration"
        )
        return MlflowSetupResult(enabled=False, tracing_ready=False)

    alog.info(f"[SUBPROCESS] Configuring MLflow for execution {execution_id}")

    # 1b. Local (OSS) MLflow — checked BEFORE the Databricks credential path:
    # it needs no credentials, and an unreachable server disables tracing for
    # the run instead of raising (see _setup_local_mlflow).
    try:
        local_target = await _configured_local_target(group_id)
    except Exception as exc:  # noqa: BLE001 — never break a run over tracing
        alog.warning("[SUBPROCESS] Local MLflow resolution failed: %s", exc)
        local_target = None

    if local_target:
        return _setup_local_mlflow(
            uri=local_target[0],
            experiment=local_target[1],
            execution_id=execution_id,
            group_id=group_id,
            alog=alog,
        )

    try:
        # 2. SPN credential check FIRST — before importing mlflow.
        credentials = _spn_credentials(alog)
        if credentials is None:
            return _not_ready("SPN credentials required")

        # 3. Import MLflow (graceful fallback if not installed)
        try:
            import mlflow
        except ImportError:
            alog.warning(
                "[SUBPROCESS] MLflow package not installed; skipping configuration"
            )
            return _not_ready("mlflow not installed")

        # 4. Auth setup: SPN only (NO OBO for MLflow)
        from src.utils.user_context import UserContext

        # contextvars are process-local. The crew subprocess also sets this
        # (process_crew_executor), so skipping it via the early returns is safe.
        if group_context:
            try:
                UserContext.set_group_context(group_context)
                _log_group_context(group_context, alog)
            except Exception as ctx_err:
                alog.warning(f"[SUBPROCESS] Could not set UserContext: {ctx_err}")

        alog.info("[SUBPROCESS] Attempting SPN credential extraction")
        try:
            auth_method = _authenticate_with_spn(credentials, alog)
        except Exception as spn_err:
            auth_method = None
            alog.warning(
                "[SUBPROCESS] SPN extraction failed: %s: %s",
                type(spn_err).__name__,
                spn_err,
            )

        if not auth_method:
            alog.warning(
                "[SUBPROCESS] SPN credential extraction failed — MLflow cannot be configured"
            )
            return _not_ready("SPN credential extraction failed")

        alog.info("[SUBPROCESS] MLflow configured with %s authentication", auth_method)

        # 4b. Tracking URI
        mlflow.set_tracking_uri("databricks")

        # 5. Experiment name + UC trace storage resolution
        target = _TraceTarget(f"/Shared/{_local_slug(teamspace_name)}")
        try:
            await _resolve_trace_target(target, group_id, teamspace_name, alog)
        except Exception as config_err:
            alog.info(
                f"[SUBPROCESS] Could not fetch MLflow config: "
                f"{config_err}, using default experiment: {target.experiment_name}"
            )
        trace_location = _uc_trace_location_for(target, alog)
        uc_trace_active = trace_location is not None
        experiment_name = target.experiment_name
        if uc_trace_active:
            experiment_name = route_to_uc_experiment(experiment_name, alog)

        # 5b. Bind the first candidate experiment MLflow accepts
        experiment: Optional[_BoundExperiment] = None
        experiment_id = None
        for _name in candidate_experiment_names(experiment_name, uc_trace_active):
            try:
                experiment = await asyncio.to_thread(
                    _set_experiment, _name, trace_location, alog
                )
                experiment_id = experiment.experiment_id
                alog.info(
                    f"[SUBPROCESS] MLflow experiment set: {_name} (ID: {experiment_id})"
                )
                break
            except Exception as exp_error:
                experiment = None
                alog.warning(
                    f"[SUBPROCESS] Could not set experiment {_name}: {exp_error}\n"
                    f"{traceback.format_exc()}"
                )
        if experiment is None:
            alog.warning("[SUBPROCESS] Could not set any MLflow experiment")

        # 6. Tracing destination
        try:
            _set_tracing_destination(experiment, uc_trace_active, alog)
        except Exception as e:
            alog.info(f"[SUBPROCESS] Could not set MLflow tracing destination: {e}")

        # 7. Enable tracing (an app run must have its private destination)
        if is_databricks_app():
            _bind_app_destination(experiment, trace_location)
        mlflow_tracing_ready = False
        try:
            mlflow.tracing.enable()
            mlflow_tracing_ready = True
            _log_tracing_enabled(alog)
        except Exception as exc:
            logger.debug("Could not read MLflow tracing state: %s", exc)

        # 8. Autologs via mlflow_integration.py
        try:
            _enable_run_autologs(uc_trace_active, alog)
        except Exception as autolog_err:
            alog.warning(
                f"[SUBPROCESS] Could not enable MLflow autologs: {autolog_err}"
            )

        # 9. Metrics/params logging synchronous (trace queues are flushed by
        # post_execution_mlflow_cleanup before the subprocess exits)
        try:
            _disable_async_logging(alog)
        except Exception as async_log_err:
            alog.info(
                f"[SUBPROCESS] MLflow async logging config not available: {async_log_err}"
            )
        _log_mlflow_state_summary(experiment, alog)

        # 10. LiteLLM tracked_completion monkey-patch
        try:
            _install_litellm_call_tracking(alog)
        except Exception as tracking_error:
            alog.warning(
                f"[SUBPROCESS] Could not set up LiteLLM tracking: {tracking_error}"
            )

        alog.info("[SUBPROCESS] MLflow configuration completed successfully")

        return MlflowSetupResult(
            enabled=True,
            tracing_ready=mlflow_tracing_ready,
            experiment_name=experiment_name,
            experiment_id=experiment_id,
            auth_method=auth_method,
            uc_trace_storage=uc_trace_active,
        )

    except Exception as mlflow_error:
        alog.error(f"[SUBPROCESS] MLflow configuration failed: {mlflow_error}")
        return _not_ready(str(mlflow_error))


def _not_ready(error: str) -> MlflowSetupResult:
    """MLflow is enabled but tracing could not be set up, for ``error``."""
    return MlflowSetupResult(enabled=True, tracing_ready=False, error=error)


async def _workspace_settings(
    session: AsyncSession, group_id: Optional[str]
) -> Tuple[bool, Optional[str]]:
    """Step 1: the workspace's MLflow enable flag and teamspace name, on one session."""
    from src.repositories.mlflow_repository import MLflowRepository

    enabled = await MLflowRepository(
        session, default_enabled=is_databricks_app()
    ).is_enabled(group_id=group_id)
    return enabled, await _teamspace_name(session, group_id)


def _log_group_context(group_context: object, alog: logging.Logger) -> None:
    """Step 4: log the group the subprocess UserContext now carries."""
    alog.info(
        f"[SUBPROCESS] Set UserContext with group_id: "
        f"{getattr(group_context, 'primary_group_id', None)}"
    )


def _disable_async_logging(alog: logging.Logger) -> None:
    """Step 9: metrics/params logging synchronous (not trace delivery)."""
    import mlflow

    mlflow.config.enable_async_logging(False)
    alog.info(
        "[SUBPROCESS] MLflow metrics async logging disabled; trace queues "
        "are flushed before subprocess exit"
    )


class _SpnCredentials(NamedTuple):
    """The app service principal the platform injected into this process."""

    host: str
    client_id: str
    client_secret: str


@dataclass
class _TraceTarget:
    """The experiment traces go to, and the UC namespace that may store them.

    Filled in place by :func:`_resolve_trace_target`, so a read that fails
    halfway keeps what it had already resolved.
    """

    experiment_name: str
    uc_catalog: Optional[str] = None
    uc_schema: Optional[str] = None
    warehouse_id: Optional[str] = None


class _BoundExperiment(Protocol):
    """The MLflow experiment a run's traces were bound to."""

    @property
    def experiment_id(self) -> str: ...


def _spn_credentials(alog: logging.Logger) -> Optional[_SpnCredentials]:
    """Step 2: the SPN credentials from the environment, or None (MLflow skipped).

    ``import mlflow`` costs ~1.1s inside the subprocess critical path
    (spawn → kickoff). Environments without SPN credentials (all local
    dev, any app without injected client credentials) skip MLflow
    anyway, so check the cheap env vars before paying the import.

    MLflow auth: use SPN credentials (DATABRICKS_CLIENT_ID /
    DATABRICKS_CLIENT_SECRET / DATABRICKS_HOST) injected by the
    Databricks Apps platform.

    NOTE: Databricks Apps proxy redacts log lines containing words
    like SECRET/TOKEN/BEARER.  Use neutral wording in all logs.
    """
    host = os.environ.get("DATABRICKS_HOST", "")
    client_id = os.environ.get("DATABRICKS_CLIENT_ID", "")
    client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")

    alog.info(
        "[SUBPROCESS] MLflow auth env — host=%s, spn_id=%s, spn_cred=%s",
        "yes" if host else "no",
        "yes" if client_id else "no",
        "yes" if client_secret else "no",
    )

    # SPN credentials are required — skip MLflow if absent
    if not (host and client_id and client_secret):
        alog.warning("[SUBPROCESS] SPN credentials required for MLflow — skipping")
        return None
    return _SpnCredentials(host, client_id, client_secret)


def _authenticate_with_spn(
    credentials: _SpnCredentials, alog: logging.Logger
) -> Optional[str]:
    """Step 4: verify the SPN credentials and keep them as the process's single auth.

    Returns ``"service_principal"``, or None when the SDK hands back an
    unexpected auth header. Failures propagate to the caller.
    """
    host, client_id, client_secret = credentials
    from databricks.sdk import WorkspaceClient as _WC

    alog.info("[SUBPROCESS] SDK imported OK")

    from databricks.sdk.useragent import with_product

    from src.utils.telemetry import KASAL_BASE, VERSION, KasalProduct

    with_product(f"{KASAL_BASE}_{KasalProduct.MLFLOW}", VERSION)
    # auth_type names the credentials passed: a PAT in the env, or a
    # DATABRICKS_AUTH_TYPE inherited from the parent mid-window, can
    # no longer redirect this client. Nothing is popped from the env.
    w = _WC(
        host=host,
        client_id=client_id,
        client_secret=client_secret,
        auth_type="oauth-m2m",
    )
    headers = w.config.authenticate()

    alog.info("[SUBPROCESS] authenticate() returned OK")
    auth_header = headers.get("Authorization", "")
    alog.info(
        "[SUBPROCESS] auth header length=%d, prefix=%s",
        len(auth_header),
        auth_header[:7] if auth_header else "(empty)",
    )
    if not auth_header.startswith("Bearer "):
        alog.warning("[SUBPROCESS] Unexpected auth header format")
        return None
    _keep_unified_oauth_env(host)
    alog.info("[SUBPROCESS] MLflow configured with SPN OAuth M2M (unified auth)")
    return "service_principal"


def _keep_unified_oauth_env(host: str) -> None:
    """Configure UNIFIED OAuth M2M auth for the rest of the process.

    SPN credentials verified. Configure UNIFIED OAuth M2M auth — the
    recommended pattern for Databricks Apps — by KEEPING host +
    client_id + client_secret so the SDK mints and refreshes tokens
    itself. This is required for MLflow UC trace storage, which builds
    its own WorkspaceClient() for the SQL-warehouse DDL. We do NOT
    downgrade to a static PAT (not recommended for Apps in production).
    """
    workspace_url = host.rstrip("/")
    if not workspace_url.startswith("http"):
        workspace_url = f"https://{workspace_url}"
    # CLIENT_ID / CLIENT_SECRET are already in the env (the platform
    # injected them; that is where they were read from above).
    os.environ["DATABRICKS_HOST"] = workspace_url
    os.environ["DATABRICKS_AUTH_TYPE"] = "oauth-m2m"
    # Remove static token vars so oauth-m2m is the SINGLE auth method
    # (the SDK errors with "more than one authorization method
    # configured" if a token is also present).
    for _k in ("DATABRICKS_TOKEN", "DATABRICKS_API_KEY"):
        os.environ.pop(_k, None)


async def _resolve_trace_target(
    target: _TraceTarget,
    group_id: Optional[str],
    teamspace_name: Optional[str],
    alog: logging.Logger,
) -> None:
    """Step 5: fill ``target`` with the experiment name and UC catalog/schema/warehouse.

    Per-teamspace by default, matching the local backend. One global
    experiment collecting every teamspace's traces makes the one you want
    unfindable on a shared workspace, which is the whole reason the local
    backend names them this way — the two backends should not disagree
    about what an experiment is called.

    NOTE this supersedes rather than renames: runs already traced to
    /Shared/kasal-crew-execution-traces stay there, and new ones land in
    the per-teamspace experiment. Nothing is lost, but history splits.
    Configure the experiment name (Configuration -> MLflow) to keep
    everything in one place.
    """
    from src.db.session import routed_scoped_session
    from src.services.databricks.workspace.service import DatabricksService

    # Not DatabricksConfigProvider here: this block ALSO reads
    # MLflowRepository off the same session, and both must see the same
    # transaction. The provider is for the standalone config read.
    async with routed_scoped_session() as session:
        databricks_service = DatabricksService(
            session=session,
            group_id=group_id,
        )
        # Resolve the experiment name from mlflowconfig.experiment_name
        # (the field Configuration.tsx saves) via the SAME primitives
        # MLflowService.configured_crew_traces_experiment uses — read
        # directly here rather than importing MLflowService, which pulls a
        # heavy `import mlflow` into this subprocess path (tests mock
        # sys.modules['mlflow'], which then breaks the import). Reading the
        # legacy databricksconfig.mlflow_experiment_name here is what
        # produced a SECOND experiment (kasal-crew-execution-traces-uc)
        # disagreeing with the configured per-teamspace name.
        from src.repositories.mlflow_repository import MLflowRepository
        from src.services.mlflow import local as _local_ns

        configured = await MLflowRepository(session).get_experiment_name(
            group_id=group_id
        )
        if teamspace_name is None:
            teamspace_name = await _teamspace_name(session, group_id)
        target.experiment_name = "/Shared/" + _local_ns.local_experiment_name(
            configured, teamspace_name
        )
        alog.info(
            f"[SUBPROCESS] Using MLflow experiment from config: {target.experiment_name}"
        )
        if is_databricks_app() and DatabricksAppInstallation.from_env().output_volume:
            target.experiment_name = (
                DatabricksAppInstallation.from_env().experiment_name(group_id or "")
            )
        fresh_config = await databricks_service.get_databricks_config()
        if fresh_config:
            # Reuse the workspace's configured catalog/schema/warehouse for
            # in-network UC trace storage (MLflow >= 3.11).
            # NOTE: the schema field is `db_schema` (Pydantic aliases it to
            # "schema"); `getattr(config, "schema")` returns BaseModel.schema
            # (a method), which MLflow then rejects with the opaque
            # "bad argument type for built-in operation".
            target.uc_catalog = getattr(fresh_config, "catalog", None)
            target.uc_schema = getattr(fresh_config, "db_schema", None)
            target.warehouse_id = getattr(fresh_config, "warehouse_id", None)


def _uc_trace_location_for(
    target: _TraceTarget, alog: logging.Logger
) -> Optional["UnityCatalog"]:
    """The UC trace location for this run, or None for the managed store."""
    # UC trace storage needs the SQL warehouse id in the environment BEFORE
    # set_experiment creates/binds the trace tables.
    if target.warehouse_id:
        os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = str(target.warehouse_id)

    alog.info(
        f"[SUBPROCESS] MLflow trace storage config — catalog={target.uc_catalog!r}, "
        f"schema={target.uc_schema!r}, warehouse_id={target.warehouse_id!r}"
    )
    return _build_uc_trace_location(
        target.uc_catalog,
        target.uc_schema,
        target.warehouse_id,
        alog,
        **({"experiment_name": target.experiment_name} if is_databricks_app() else {}),
    )


def _set_experiment(
    name: str, trace_location: Optional["UnityCatalog"], alog: logging.Logger
) -> _BoundExperiment:
    """Step 5b: bind ``name``. Keep an existing UC destination; defaults only
    provision new ones."""
    import mlflow

    if trace_location is not None:
        exp: _BoundExperiment = select_experiment(mlflow, name, trace_location)
        log_trace_storage(alog, "SUBPROCESS", exp)
        return exp
    return mlflow.set_experiment(name)


def _set_tracing_destination(
    experiment: Optional[_BoundExperiment],
    uc_trace_active: bool,
    alog: logging.Logger,
) -> None:
    """Step 6: the tracing destination (left to UC auto-resolution when active)."""
    import mlflow
    from mlflow.tracing.destination import Databricks as _MlflowDbxDest

    if experiment is None:
        alog.info("[SUBPROCESS] MLflow tracing destination not set (no experiment)")
    elif uc_trace_active:
        # Do NOT pin the destination to Databricks(experiment_id). That
        # resolves to an MlflowExperimentLocation, which makes MLflow's
        # provider._get_span_processors SKIP UC auto-resolution and route
        # spans to managed (artifact) storage instead of the UC Delta
        # tables. Leaving the destination unset lets MLflow resolve the
        # active experiment's UnityCatalog trace_location and install
        # DatabricksUCTableSpanProcessor -> `<prefix>_otel_*` tables.
        alog.info(
            "[SUBPROCESS] UC trace storage: destination auto-resolves to the "
            f"experiment's UnityCatalog location (experiment {experiment.experiment_id}); "
            "Databricks experiment-id destination intentionally NOT set"
        )
    else:
        mlflow.tracing.set_destination(
            _MlflowDbxDest(experiment_id=str(experiment.experiment_id))  # type: ignore[arg-type]  # stub gap
        )
        alog.info(
            f"[SUBPROCESS] MLflow tracing destination set to experiment {experiment.experiment_id}"
        )


def _bind_app_destination(
    experiment: Optional[_BoundExperiment],
    trace_location: Optional["UnityCatalog"],
) -> None:
    """Step 7: bind an app run's private trace destination, or refuse to trace."""
    if experiment is None or trace_location is None:
        raise RuntimeError("Could not provision the private MLflow trace destination")
    from src.services.mlflow.trace_context import bind_destination

    bind_destination(getattr(experiment, "trace_location", None) or trace_location)


def _log_tracing_enabled(alog: logging.Logger) -> None:
    """Step 7: log that tracing is on, with MLflow's own view when it has one."""
    import mlflow

    is_enabled_fn = getattr(getattr(mlflow, "tracing", None), "is_enabled", None)
    if callable(is_enabled_fn):
        alog.info(f"[SUBPROCESS] MLflow tracing enabled (is_enabled={is_enabled_fn()})")
    else:
        alog.info("[SUBPROCESS] MLflow tracing enabled")


def _enable_run_autologs(uc_trace_active: bool, alog: logging.Logger) -> None:
    """Step 8: autologs via mlflow_integration.py.

    Native MLflow autolog (crewai + litellm) is what produces the spans
    that flow through MLflow's own tracer. With UC trace storage active
    those spans are written to the `<prefix>_otel_*` Delta tables by
    DatabricksUCTableSpanExporter (log_spans -> warehouse, no localhost
    sidecar). The inline start_root_trace wrapper (execute_with_mlflow_trace,
    gated on otel_exporter_active=False) adds the named root span; autolog
    nests the agent/LLM child spans under it. In both UC and legacy modes
    we enable the same autologs — the difference is only the destination
    (UC tables vs managed experiment).
    """
    from src.services.mlflow.integration import enable_autologs as _enable_autologs

    _enable_autologs(
        global_autolog=True,
        global_log_traces=True,
        crewai_autolog=True,
        litellm_spans_only=True,
    )
    if uc_trace_active:
        alog.info(
            "[SUBPROCESS] Native MLflow autolog enabled — spans route to UC "
            "Delta tables via DatabricksUCTableSpanExporter"
        )
    else:
        alog.info("[SUBPROCESS] Autologs configured via tracing service")


def _log_mlflow_state_summary(
    experiment: Optional[_BoundExperiment], alog: logging.Logger
) -> None:
    """Step 9: log the tracking URI, host and experiment the run ended up with."""
    import mlflow

    alog.info(f"[SUBPROCESS] MLflow tracking URI: {mlflow.get_tracking_uri()}")
    alog.info(
        f"[SUBPROCESS] DATABRICKS_HOST: {os.environ.get('DATABRICKS_HOST', '<unset>')}"
    )
    if experiment is not None:
        alog.info(f"[SUBPROCESS] MLflow experiment ID: {experiment.experiment_id}")


def _install_litellm_call_tracking(alog: logging.Logger) -> None:
    """Step 10: wrap ``litellm.completion`` to log every call and its response.

    Each call runs inside a fallback MLflow span; the wrapper never changes
    what the call returns or raises.
    """
    from functools import wraps

    import litellm

    original_completion = litellm.completion

    @wraps(original_completion)
    def tracked_completion(*args: Any, **kwargs: Any) -> Any:
        import time as _llm_time

        model = kwargs.get("model", "unknown")
        llm_start_time = _llm_time.time()
        alog.info(f"[SUBPROCESS] LiteLLM call START - Model: {model}")

        # Log last active trace id before call
        try:
            _log_last_active_trace_id(alog, "pre-call")
        except Exception as exc:
            logger.debug("Could not read pre-call trace id: %s", exc)

        # Execute with manual nested span as fallback
        result = None
        try:
            try:
                import mlflow as _ml

                span_name = f"litellm.completion:{model}"
                with _ml.start_span(name=span_name) as _span:
                    try:
                        _span.set_attribute("model", model)
                        _span.set_attribute("mlflow_span_fallback", True)
                    except Exception as exc:
                        logger.debug("Could not set span attr: %s", exc)
                    result = original_completion(*args, **kwargs)
            except Exception as _span_err:
                if (
                    "mlflow" in str(_span_err).lower()
                    or "span" in str(_span_err).lower()
                ):
                    alog.warning(
                        f"[SUBPROCESS] Fallback MLflow span failed: {_span_err}"
                    )
                    result = original_completion(*args, **kwargs)
                else:
                    raise
        except Exception as _llm_err:
            llm_duration = _llm_time.time() - llm_start_time
            alog.error(
                f"[SUBPROCESS] LiteLLM call FAILED - Model: {model}, "
                f"Duration: {llm_duration:.2f}s, Error: {str(_llm_err)[:500]}"
            )
            raise

        llm_duration = _llm_time.time() - llm_start_time

        # Log last active trace id after call
        try:
            _log_last_active_trace_id(alog, "post-call")
        except Exception as exc:
            logger.debug("Could not read post-call trace id: %s", exc)

        # Log response details
        try:
            _log_llm_response(result, model, llm_duration, alog)
        except Exception as log_err:
            alog.warning(f"[SUBPROCESS] Could not log response details: {log_err}")

        alog.info(
            f"[SUBPROCESS] LiteLLM call COMPLETED - Model: {model}, "
            f"Duration: {llm_duration:.2f}s"
        )
        return result

    litellm.completion = tracked_completion
    alog.info("[SUBPROCESS] LiteLLM call tracking enabled (with fallback MLflow span)")


def _log_last_active_trace_id(alog: logging.Logger, phase: str) -> None:
    """Log MLflow's last active trace id around an LLM call (``phase``)."""
    import mlflow as _ml_trace

    get_last = getattr(
        getattr(_ml_trace, "tracing", None),
        "get_last_active_trace_id",
        None,
    )
    if callable(get_last):
        alog.info(f"[SUBPROCESS] - Last active trace id ({phase}): {get_last()}")


def _log_llm_response(
    result: object, model: object, llm_duration: float, alog: logging.Logger
) -> None:
    """Log whether an LLM response carries content, and why not when it does not."""
    if result is None:
        alog.error(
            f"[SUBPROCESS] LLM Response is None - Model: {model}, "
            f"Duration: {llm_duration:.2f}s"
        )
        return
    choices = getattr(result, "choices", None)
    if choices is None:
        alog.error(
            f"[SUBPROCESS] LLM Response has no 'choices' - Model: {model}, "
            f"Duration: {llm_duration:.2f}s, Type: {type(result)}"
        )
        return
    if len(choices) == 0:
        alog.error(
            f"[SUBPROCESS] LLM Response 'choices' is empty - Model: {model}, "
            f"Duration: {llm_duration:.2f}s"
        )
        return
    message = getattr(choices[0], "message", None)
    if message is None:
        alog.error(
            f"[SUBPROCESS] LLM Response choice has no 'message' - "
            f"Model: {model}, Duration: {llm_duration:.2f}s"
        )
        return
    content = getattr(message, "content", None)
    if content is None or content == "":
        alog.error(
            f"[SUBPROCESS] LLM Response content is None/empty - "
            f"Model: {model}, Duration: {llm_duration:.2f}s"
        )
        reasoning = getattr(message, "reasoning_content", None)
        if reasoning:
            alog.info(
                f"[SUBPROCESS] LLM has reasoning_content: " f"{str(reasoning)[:200]}..."
            )
        return
    alog.info(
        f"[SUBPROCESS] LLM Response OK - Model: {model}, "
        f"Content length: {len(content)}, "
        f"Duration: {llm_duration:.2f}s"
    )


# ---------------------------------------------------------------------------
# Runtime helpers – called by executors *after* configure_mlflow_in_subprocess
# ---------------------------------------------------------------------------


def _try_import_mlflow() -> Any:
    """Import mlflow if available; return None otherwise."""
    try:
        import mlflow

        return mlflow
    except ImportError:
        return None


def log_mlflow_state(
    phase: str,
    async_logger: Optional[logging.Logger] = None,
) -> None:
    """Log MLflow runtime state for diagnostics.

    Safe to call even when mlflow is not installed – becomes a no-op.

    Args:
        phase: Human-readable label such as ``"pre-exec"`` or ``"post-exec"``.
        async_logger: Logger routed to the subprocess log file.
    """
    alog = async_logger or logger
    mlflow = _try_import_mlflow()
    if mlflow is None:
        alog.info(f"[SUBPROCESS] MLflow not available; skipping {phase} state logs")
        return

    alog.info(f"[SUBPROCESS] MLflow state ({phase}):")
    try:
        try:
            # crewai used to be logged here too. It is no longer installed or
            # imported anywhere in Kasal — the agent runtime is first-party code
            # under services/execution/runtime — so the import only ever
            # succeeded in resolving to nothing and fell into the except below.
            import litellm as _lt

            alog.info(
                f"[SUBPROCESS] - Versions: mlflow={getattr(mlflow, '__version__', '?')}, "
                f"litellm={getattr(_lt, '__version__', '?')}"
            )
        except Exception:
            alog.info(
                f"[SUBPROCESS] - Versions: mlflow={getattr(mlflow, '__version__', '?')}"
            )

        alog.info(f"[SUBPROCESS] - Tracking URI: {mlflow.get_tracking_uri()}")

        # Active run info
        try:
            active_run = mlflow.active_run()
            if active_run:
                alog.info(f"[SUBPROCESS] - Active run: {active_run.info.run_id}")
            else:
                alog.info("[SUBPROCESS] - No active run (traces may be run-less)")
        except Exception as e:
            alog.info(f"[SUBPROCESS] - Error checking active run: {e}")

        # Last active trace id
        try:
            get_last = getattr(
                getattr(mlflow, "tracing", None),
                "get_last_active_trace_id",
                None,
            )
            if callable(get_last):
                alog.info(
                    f"[SUBPROCESS] - Last active trace id ({phase}): {get_last()}"
                )
        except Exception as e:
            alog.info(f"[SUBPROCESS] - Could not get last trace id ({phase}): {e}")
    except Exception as e:
        alog.info(f"[SUBPROCESS] - Error logging MLflow state: {e}")


async def capture_trace_and_update_execution(
    execution_id: str,
    experiment_name: Optional[str],
    group_id: Optional[str],
    async_logger: Optional[logging.Logger] = None,
) -> Optional[str]:
    """Capture the last MLflow trace ID and persist it on the execution record.

    Args:
        execution_id: Execution to update.
        experiment_name: MLflow experiment name (for the execution record).
        group_id: Optional tenant group ID.
        async_logger: Logger routed to the subprocess log file.

    Returns:
        The captured trace ID, or ``None`` if unavailable.
    """
    alog = async_logger or logger
    try:
        from src.services.mlflow.integration import (
            update_execution_trace_id as _update_trace,
        )
        from src.services.mlflow.tracing import get_last_active_trace_id as _get_last_id

        last_trace_id = _get_last_id()
        if last_trace_id:
            alog.info(f"[SUBPROCESS] - Last active trace id: {last_trace_id}")
            from src.utils.databricks_app import fallback_trace_experiment

            exp = experiment_name or fallback_trace_experiment(group_id) or ""
            await _update_trace(
                execution_id=execution_id,
                trace_id=last_trace_id,
                experiment_name=exp,
                group_id=group_id,
            )
            alog.info(
                f"[SUBPROCESS] - Stored MLflow trace ID {last_trace_id} in execution history"
            )
        else:
            alog.info("[SUBPROCESS] - No last active trace id available")
        return last_trace_id
    except Exception as e:
        alog.warning(f"[SUBPROCESS] - Failed to capture/store trace ID: {e}")
        return None


def set_trace_attributes(
    span: Any,
    config: dict,
    async_logger: Optional[logging.Logger] = None,
    run_name: Optional[str] = None,
) -> None:
    """Set execution metadata attributes on a root trace span.

    Works for both crew and flow configurations.

    Args:
        span: The MLflow LiveSpan / trace object.
        config: Execution configuration dict with keys like ``run_name``,
            ``version``, ``process``, ``agents``, ``tasks``, ``model_name``.
        async_logger: Logger routed to the subprocess log file.
        run_name: Pre-resolved run name (from ``session.trace_run_name``) so
            ``execution.name`` matches the root span name; falls back to the
            same derivation when not supplied.
    """
    alog = async_logger or logger
    if span is None or not hasattr(span, "set_attribute"):
        return
    try:
        span.set_attribute("execution.name", run_name or trace_run_name(config))
        span.set_attribute("execution.version", config.get("version", "1.0"))
        span.set_attribute(
            "execution.process_type", config.get("process", "sequential")
        )
        span.set_attribute("execution.agent_count", len(config.get("agents", [])))
        span.set_attribute("execution.task_count", len(config.get("tasks", [])))
        if config.get("model_name"):
            span.set_attribute("execution.model", config["model_name"])
    except Exception as e:
        alog.debug(f"[SUBPROCESS] Could not set trace attributes: {e}")


def extract_trace_outputs(
    result: Any,
    async_logger: Optional[logging.Logger] = None,
) -> dict:
    """Extract trace-friendly outputs from a CrewAI result object.

    Args:
        result: The object returned by ``crew.kickoff()`` or similar.
        async_logger: Logger routed to the subprocess log file.

    Returns:
        Dictionary suitable for ``span.set_outputs()``.
    """
    alog = async_logger or logger
    outputs: dict = {}
    try:
        if hasattr(result, "raw"):
            outputs["raw"] = result.raw
        if hasattr(result, "pydantic"):
            outputs["pydantic"] = result.pydantic
        if hasattr(result, "json_dict"):
            outputs["json_dict"] = result.json_dict
        if hasattr(result, "tasks_output"):
            outputs["tasks_output"] = [
                {
                    "description": (
                        task.description if hasattr(task, "description") else str(task)
                    ),
                    "name": (task.name if hasattr(task, "name") else "Unknown"),
                    "output": (task.raw if hasattr(task, "raw") else str(task)),
                }
                for task in (
                    result.tasks_output if hasattr(result, "tasks_output") else []
                )
            ]
        if hasattr(result, "token_usage"):
            outputs["token_usage"] = result.token_usage
    except Exception as e:
        alog.debug(f"[SUBPROCESS] Could not extract trace outputs: {e}")
    return outputs


# ---------------------------------------------------------------------------
# High-level execution wrapper — wraps crew/flow kickoff in an MLflow root trace
# ---------------------------------------------------------------------------


def execute_with_mlflow_trace(
    kickoff_fn: Callable[[], Any],
    mlflow_result: Optional[MlflowSetupResult],
    crew_config: dict,
    inputs: Optional[dict] = None,
    async_logger: Optional[logging.Logger] = None,
    execution_id: Optional[str] = None,
) -> Any:
    """Execute a crew/flow kickoff wrapped in an MLflow root trace.

    If MLflow tracing is not ready, executes the kickoff directly without
    any MLflow involvement.  The executor never sees ``import mlflow``.

    Args:
        kickoff_fn: Zero-arg callable that runs the crew/flow (e.g.
            ``lambda: crew.kickoff(inputs=inputs)``).
        mlflow_result: Result from ``configure_mlflow_in_subprocess``.
        crew_config: Execution configuration dict (used for trace attributes).
        inputs: Optional inputs dict for trace metadata.
        async_logger: Logger routed to the subprocess log file.

    Returns:
        The result from ``kickoff_fn()``.
    """
    alog = async_logger or logger

    if not mlflow_result or not mlflow_result.tracing_ready:
        return kickoff_fn()

    from src.services.mlflow.session import session_id_from, tag_session

    mlflow_result.session_id = session_id_from(crew_config, inputs)

    # When OTel MLflow exporter is active, it handles trace creation —
    # skip the inline wrapper to avoid duplicate traces.
    if mlflow_result.otel_exporter_active:
        alog.info(
            "[SUBPROCESS] OTel MLflow exporter active, executing without inline trace wrapper"
        )
        return kickoff_fn()

    # Import the root trace context manager from tracing service
    try:
        from src.services.mlflow.tracing import start_root_trace
    except ImportError:
        alog.warning(
            "[SUBPROCESS] start_root_trace not available, executing without trace"
        )
        return kickoff_fn()

    run_name = trace_run_name(crew_config, inputs, execution_id)
    trace_name = f"crew_kickoff:{run_name}"
    trace_inputs = {**(inputs or {}), "run_name": run_name}

    with start_root_trace(trace_name, trace_inputs) as root_span:
        tag_session(root_span, mlflow_result.session_id)
        # Set execution attributes on the root span
        set_trace_attributes(root_span, crew_config, alog, run_name=run_name)

        # Execute the crew/flow
        result = kickoff_fn()

        # Extract outputs and set on trace
        outputs = extract_trace_outputs(result, alog)
        if outputs and root_span is not None and hasattr(root_span, "set_outputs"):
            try:
                root_span.set_outputs(outputs)
            except Exception as exc:
                logger.debug("Could not set root span outputs: %s", exc)

        return result


async def execute_with_mlflow_trace_async(
    kickoff_coro_fn: Callable[..., Any],
    mlflow_result: Optional[MlflowSetupResult],
    flow_config: dict,
    inputs: Optional[dict] = None,
    async_logger: Optional[logging.Logger] = None,
    trace_label: str = "flow_kickoff",
    execution_id: Optional[str] = None,
    **kickoff_kwargs: Any,
) -> Any:
    """Async variant: wraps an awaitable kickoff in an MLflow root trace.

    Args:
        kickoff_coro_fn: Async callable whose result we ``await``.
        mlflow_result: Result from ``configure_mlflow_in_subprocess``.
        flow_config: Execution configuration dict (used for trace attributes).
        inputs: Optional inputs dict for trace metadata.
        async_logger: Logger routed to the subprocess log file.
        trace_label: Prefix for the MLflow root-trace name. Defaults to
            ``"flow_kickoff"``; crew executors pass ``"crew_kickoff"`` so crew
            runs are not mislabeled as flows.
        **kickoff_kwargs: Forwarded to ``kickoff_coro_fn``.

    Returns:
        The awaited result.
    """
    alog = async_logger or logger

    if not mlflow_result or not mlflow_result.tracing_ready:
        return await kickoff_coro_fn(**kickoff_kwargs)

    from src.services.mlflow.session import session_id_from, tag_session

    mlflow_result.session_id = session_id_from(flow_config, inputs)

    # When OTel MLflow exporter is active, it handles trace creation —
    # skip the inline wrapper to avoid duplicate traces.
    if mlflow_result.otel_exporter_active:
        alog.info(
            "[SUBPROCESS] OTel MLflow exporter active, executing without inline trace wrapper"
        )
        return await kickoff_coro_fn(**kickoff_kwargs)

    try:
        from src.services.mlflow.tracing import start_root_trace
    except ImportError:
        alog.warning(
            "[SUBPROCESS] start_root_trace not available, executing without trace"
        )
        return await kickoff_coro_fn(**kickoff_kwargs)

    run_name = trace_run_name(flow_config, inputs, execution_id)
    trace_name = f"{trace_label}:{run_name}"
    trace_inputs = {**(inputs or {}), "run_name": run_name}

    with start_root_trace(trace_name, trace_inputs) as root_span:
        tag_session(root_span, mlflow_result.session_id)
        set_trace_attributes(root_span, flow_config, alog, run_name=run_name)
        result = await kickoff_coro_fn(**kickoff_kwargs)
        outputs = extract_trace_outputs(result, alog)
        if outputs and root_span is not None and hasattr(root_span, "set_outputs"):
            try:
                root_span.set_outputs(outputs)
            except Exception as exc:
                logger.debug("Could not set root span outputs: %s", exc)
        return result


# ---------------------------------------------------------------------------
# High-level post-execution cleanup — the ONLY function executors need to call
# ---------------------------------------------------------------------------


async def post_execution_mlflow_cleanup(
    mlflow_result: Optional[MlflowSetupResult],
    execution_id: str,
    group_id: Optional[str] = None,
    async_logger: Optional[logging.Logger] = None,
) -> None:
    """Post-execution MLflow cleanup: flush, capture trace ID, and stop writers.

    This is the **single entry-point** executors call after crew/flow execution.
    It is a no-op when ``mlflow_result`` is ``None`` or tracing was not ready.

    Order matters: we flush async logging FIRST so that autolog traces created
    during ``crew.kickoff()`` are committed before we attempt to read the last
    active trace ID.

    Args:
        mlflow_result: Result from ``configure_mlflow_in_subprocess`` (may be None).
        execution_id: Execution ID for the trace record update.
        group_id: Optional tenant group ID.
        async_logger: Logger routed to the subprocess log file.
    """
    import asyncio

    alog = async_logger or logger

    if not mlflow_result or not mlflow_result.tracing_ready:
        return

    # 1. Flush MLflow async logging FIRST — autolog traces are queued
    #    asynchronously and must be committed before we can read trace IDs.
    try:
        from src.services.mlflow.tracing import flush_async_logging as _flush_mlflow

        await _flush_mlflow(async_logger=alog)
    except Exception as e:
        alog.warning(f"[SUBPROCESS] MLflow flush error: {e}")

    # Brief wait for HTTP transport to complete after flush
    await asyncio.sleep(1.0)

    # 2. Post-execution state log (now shows correct trace ID after flush)
    log_mlflow_state("post-exec", alog)

    # 3. Capture last MLflow trace ID and persist it on the execution record
    await capture_trace_and_update_execution(
        execution_id=execution_id,
        experiment_name=mlflow_result.experiment_name,
        group_id=group_id,
        async_logger=alog,
    )

    # 4. Flush and stop LogWriterTask writer (CrewAI-specific)
    try:
        from src.services.mlflow.integration import (
            flush_and_stop_writers as _flush_stop,
        )

        await _flush_stop(async_logger=alog)
    except Exception as e:
        alog.warning(f"[SUBPROCESS] MLflow flush/stop error: {e}")
