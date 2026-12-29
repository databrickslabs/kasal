"""Centralized MLflow subprocess setup for Kasal executors.

Both crew and flow executors call ``configure_mlflow_in_subprocess()`` to get
consistent MLflow tracing setup, and ``post_execution_mlflow_cleanup()`` after
the run. Setup covers:

- Databricks authentication (SPN-only) — ``subprocess_auth``
- Tracking URI, experiment and UC trace storage — ``trace_target``
- Tracing destination and autolog enablement
- Async logging configuration
- LiteLLM ``tracked_completion`` monkey-patch — ``litellm_call_tracking``

Every step's failure handling lives in ``configure_mlflow_in_subprocess``: a
failing step never raises out of it. The root trace around a kickoff is
``run_trace``; the names callers import from here are re-exported.
"""

from __future__ import annotations

import asyncio
import logging
import os
import traceback
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Optional, Tuple, TypeVar

from src.config.settings import settings
from src.services.mlflow.litellm_call_tracking import install_litellm_call_tracking
from src.services.mlflow.run_trace import (
    close_root_span,
)
from src.services.mlflow.run_trace import extract_trace_outputs as extract_trace_outputs
from src.services.mlflow.run_trace import (
    open_root_span,
    root_trace,
)
from src.services.mlflow.run_trace import set_trace_attributes as set_trace_attributes
from src.services.mlflow.run_trace import (
    wants_root_trace,
)
from src.services.mlflow.setup_result import MlflowSetupResult as MlflowSetupResult
from src.services.mlflow.setup_result import not_ready
from src.services.mlflow.subprocess_auth import authenticate_with_spn, spn_credentials
from src.services.mlflow.subprocess_tracing import (
    disable_async_logging,
    enable_run_autologs,
    log_mlflow_state_summary,
    log_tracing_enabled,
)
from src.services.mlflow.trace_target import (
    BoundExperiment,
    TraceTarget,
    bind_app_destination,
    resolve_trace_target,
    set_experiment,
    teamspace_name,
    uc_trace_location_for,
)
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
from src.utils.databricks_app import is_databricks_app

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession


logger = logging.getLogger(__name__)

T = TypeVar("T")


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
            await teamspace_name(session, group_id),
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
    teamspace: Optional[str] = None
    if not legacy_enabled or is_databricks_app():
        try:
            from src.db.session import routed_scoped_session

            async with routed_scoped_session() as session:
                enabled_for_workspace, teamspace = await _workspace_settings(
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
        credentials = spn_credentials(alog)
        if credentials is None:
            return not_ready("SPN credentials required")

        # 3. Import MLflow (graceful fallback if not installed)
        try:
            import mlflow
        except ImportError:
            alog.warning(
                "[SUBPROCESS] MLflow package not installed; skipping configuration"
            )
            return not_ready("mlflow not installed")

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
            auth_method = authenticate_with_spn(credentials, alog)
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
            return not_ready("SPN credential extraction failed")

        alog.info("[SUBPROCESS] MLflow configured with %s authentication", auth_method)

        # 4b. Tracking URI
        mlflow.set_tracking_uri("databricks")

        # 5. Experiment name + UC trace storage resolution
        target = TraceTarget(f"/Shared/{_local_slug(teamspace)}")
        try:
            await resolve_trace_target(target, group_id, teamspace, alog)
        except Exception as config_err:
            alog.info(
                f"[SUBPROCESS] Could not fetch MLflow config: "
                f"{config_err}, using default experiment: {target.experiment_name}"
            )
        trace_location = uc_trace_location_for(target, alog)
        uc_trace_active = trace_location is not None
        experiment_name = target.experiment_name
        if uc_trace_active:
            experiment_name = route_to_uc_experiment(experiment_name, alog)

        # 5b. Bind the first candidate experiment MLflow accepts
        experiment: Optional[BoundExperiment] = None
        experiment_id = None
        for _name in candidate_experiment_names(experiment_name, uc_trace_active):
            try:
                experiment = await asyncio.to_thread(
                    set_experiment, _name, trace_location, alog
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
            bind_app_destination(experiment, trace_location)
        mlflow_tracing_ready = False
        try:
            mlflow.tracing.enable()
            mlflow_tracing_ready = True
            log_tracing_enabled(alog)
        except Exception as exc:
            logger.debug("Could not read MLflow tracing state: %s", exc)

        # 8. Autologs via mlflow_integration.py
        try:
            enable_run_autologs(uc_trace_active, alog)
        except Exception as autolog_err:
            alog.warning(
                f"[SUBPROCESS] Could not enable MLflow autologs: {autolog_err}"
            )

        # 9. Metrics/params logging synchronous (trace queues are flushed by
        # post_execution_mlflow_cleanup before the subprocess exits)
        try:
            disable_async_logging(alog)
        except Exception as async_log_err:
            alog.info(
                f"[SUBPROCESS] MLflow async logging config not available: {async_log_err}"
            )
        log_mlflow_state_summary(experiment, alog)

        # 10. LiteLLM tracked_completion monkey-patch
        try:
            install_litellm_call_tracking(alog)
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
        return not_ready(str(mlflow_error))


async def _workspace_settings(
    session: AsyncSession, group_id: Optional[str]
) -> Tuple[bool, Optional[str]]:
    """Step 1: the workspace's MLflow enable flag and teamspace name, on one session."""
    from src.repositories.mlflow_repository import MLflowRepository

    enabled = await MLflowRepository(
        session, default_enabled=is_databricks_app()
    ).is_enabled(group_id=group_id)
    return enabled, await teamspace_name(session, group_id)


def _log_group_context(group_context: object, alog: logging.Logger) -> None:
    """Step 4: log the group the subprocess UserContext now carries."""
    alog.info(
        f"[SUBPROCESS] Set UserContext with group_id: "
        f"{getattr(group_context, 'primary_group_id', None)}"
    )


def _set_tracing_destination(
    experiment: Optional[BoundExperiment],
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


# ---------------------------------------------------------------------------
# Runtime helpers – called by executors *after* configure_mlflow_in_subprocess
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# High-level execution wrapper — wraps crew/flow kickoff in an MLflow root trace
# ---------------------------------------------------------------------------


def execute_with_mlflow_trace(
    kickoff_fn: Callable[[], T],
    mlflow_result: Optional[MlflowSetupResult],
    crew_config: dict,
    inputs: Optional[dict] = None,
    async_logger: Optional[logging.Logger] = None,
    execution_id: Optional[str] = None,
) -> T:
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
    if not wants_root_trace(mlflow_result, crew_config, inputs, alog):
        return kickoff_fn()

    from src.services.mlflow.tracing import start_root_trace

    trace = root_trace(crew_config, inputs, execution_id, "crew_kickoff")
    with start_root_trace(trace.name, trace.inputs) as root_span:
        open_root_span(root_span, trace, crew_config, alog)
        result = kickoff_fn()
        close_root_span(root_span, result, alog)
        return result


async def execute_with_mlflow_trace_async(
    kickoff_coro_fn: Callable[..., Awaitable[T]],
    mlflow_result: Optional[MlflowSetupResult],
    flow_config: dict,
    inputs: Optional[dict] = None,
    async_logger: Optional[logging.Logger] = None,
    trace_label: str = "flow_kickoff",
    execution_id: Optional[str] = None,
    **kickoff_kwargs: object,
) -> T:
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
    if not wants_root_trace(mlflow_result, flow_config, inputs, alog):
        return await kickoff_coro_fn(**kickoff_kwargs)

    from src.services.mlflow.tracing import start_root_trace

    trace = root_trace(flow_config, inputs, execution_id, trace_label)
    with start_root_trace(trace.name, trace.inputs) as root_span:
        open_root_span(root_span, trace, flow_config, alog)
        result = await kickoff_coro_fn(**kickoff_kwargs)
        close_root_span(root_span, result, alog)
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
