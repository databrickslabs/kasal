import asyncio
from typing import TYPE_CHECKING, Any, Dict, Optional

from databricks.sdk.useragent import with_product
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.repositories.mlflow_repository import MLflowRepository
from src.services.execution.run_records import RunRecordService
from src.services.mlflow.run_links import (
    auth_workspace,
    evaluation_input_text,
    evaluation_prediction_text,
    run_trace_id,
    trace_deeplink,
)
from src.services.prompt_optimization.gepa.reflection import DEFAULT_JUDGE_SAMPLES
from src.services.settings.models import ModelConfigService
from src.utils.auth_context import AuthContext
from src.utils.databricks_app import DatabricksAppInstallation, is_databricks_app
from src.utils.telemetry import KASAL_BASE, VERSION, KasalProduct
from src.utils.user_context import GroupContext

# Register User-Agent for Databricks SDK / MLflow calls (module-level)
with_product(
    f"{KASAL_BASE}_{KasalProduct.MLFLOW}", VERSION
)  # kasal_mlflow/0.1.0 User-Agent

# Route MLflowService logs to system.log for user visibility
if TYPE_CHECKING:
    from src.services.mlflow.evaluation_runner import MLflowEvaluationRunner

logger = LoggerManager.get_instance().system

#: Built-in defaults for the Advanced MLflow settings (Configuration → MLflow).
DEFAULT_EVALUATION_MAX_ROWS = 200
DEFAULT_OPTIMIZATION_JUDGE_SAMPLES = DEFAULT_JUDGE_SAMPLES


class MLflowService:
    """
    Service layer for MLflow enable/disable and status queries, plus evaluation triggers.
    """

    def __init__(self, session: AsyncSession, group_id: Optional[str]) -> None:
        """
        Initialize MLflow service.

        Args:
            session: Database session
            group_id: Group ID for multi-tenant isolation (REQUIRED for security)

        Raises:
            ValueError: If group_id is None or empty
        """
        if not group_id:
            raise ValueError(
                "SECURITY: group_id is REQUIRED for MLflowService. "
                "All API key operations must be scoped to a group for multi-tenant isolation."
            )
        self.session = session
        self.group_id = group_id
        self.repo = MLflowRepository(session, default_enabled=is_databricks_app())
        # Runs belong to ExecutionService — mlflow only reads them to attach traces,
        # so it goes through that service rather than its repository.
        self.execution_service = RunRecordService(session)
        # SECURITY: Pass group_id for multi-tenant isolation
        self.model_config_service = ModelConfigService(session, group_id=group_id)

    async def is_enabled(self) -> bool:
        return await self.repo.is_enabled(group_id=self.group_id)

    async def set_enabled(self, enabled: bool) -> bool:
        ok = await self.repo.set_enabled(enabled=enabled, group_id=self.group_id)
        if ok:
            await self.session.commit()
            self._invalidate_parent_setup()
        return ok

    @staticmethod
    def _invalidate_parent_setup() -> None:
        """Drop the memoized parent-process setup so an enable toggle takes
        effect on the next dispatch instead of after the cache TTL. Called
        AFTER the commit, so the next dispatch reads the new value."""
        from src.services.otel_tracing.mlflow_parent_setup import (
            invalidate_parent_mlflow_cache,
        )

        invalidate_parent_mlflow_cache()

    # Evaluation toggle
    async def is_evaluation_enabled(self) -> bool:
        return await self.repo.is_evaluation_enabled(group_id=self.group_id)

    async def set_evaluation_enabled(self, enabled: bool) -> bool:
        ok = await self.repo.set_evaluation_enabled(
            enabled=enabled, group_id=self.group_id
        )
        if ok:
            await self.session.commit()
        return ok

    async def get_settings(self) -> Dict[str, Any]:
        """Everything the MLflow configuration section renders.

        The BACKEND half is derived, never stored: Databricks when a workspace
        is configured, else a local OSS server, else nothing. A stored preference
        could only ever disagree with what is actually available.
        """
        import asyncio

        from src.services.mlflow import local

        enabled = await self.is_enabled()
        evaluation_enabled = await self.repo.is_evaluation_enabled(
            group_id=self.group_id
        )
        experiment_name = await self.repo.get_experiment_name(group_id=self.group_id)
        teamspace = await self._teamspace_name()

        experiment = local.local_experiment_name(experiment_name, teamspace)

        # ALWAYS describe both Databricks and local, marking each `available` or
        # not, so the UI can render every backend as a row (available ones live,
        # unavailable ones greyed out) — the user sees the full picture rather
        # than only whatever happens to exist. Which one a run uses is unchanged
        # (see `backend` below); this list is purely informational.
        workspace_url = await self._configured_workspace_url()
        databricks_available = bool(workspace_url)
        # Show the SAME experiment traces/judges/GEPA use — the -uc name on
        # Databricks — so what the admin attaches matches where traces land.
        databricks_experiment = (
            await self.configured_crew_traces_experiment()
            if databricks_available
            else None
        )
        databricks_backend = {
            "kind": "databricks",
            "available": databricks_available,
            "uri": workspace_url,
            # Reachability for Databricks is an auth question, not a socket one,
            # so it is deliberately not answered here.
            "reachable": None,
            "experiment": databricks_experiment,
            "url": f"{workspace_url}/ml/experiments" if databricks_available else None,
        }
        resource_error = None
        if is_databricks_app():
            from src.services.databricks.workspace.service import DatabricksService

            installed = await DatabricksService(
                self.session, group_id=self.group_id
            ).get_databricks_config()
            resource_error = installed.resource_error if installed else None
        local_uri = await self.configured_local_uri()
        local_available = bool(local_uri)
        local_backend = {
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
        available = [databricks_backend, local_backend]

        # The ACTIVE backend — resolution unchanged: Databricks wins when a
        # workspace is configured, else a local server, else none.
        if databricks_available:
            backend = databricks_backend
        elif local_available:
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
            "evaluation_judge_model": await self.repo.get_evaluation_judge_model(
                group_id=self.group_id
            ),
            **await self.advanced_settings(),
            "local_tracking_uri": await self.repo.get_local_tracking_uri(
                group_id=self.group_id
            ),
            "backend": backend,
            "available": available,
        }

    async def update_settings(
        self,
        enabled: Optional[bool] = None,
        evaluation_enabled: Optional[bool] = None,
        experiment_name: Optional[str] = None,
        evaluation_judge_model: Optional[str] = None,
        advanced: Optional[Dict[str, Optional[int]]] = None,
        local_tracking_uri: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Apply a partial update; an omitted field is left alone.

        ``advanced`` holds only the Advanced fields the caller sent; a None value
        resets that field to its built-in default.

        All-or-nothing: every field is validated BEFORE anything is written, and
        the writes are committed together. A rejected field therefore leaves the
        stored settings exactly as they were — previously each setter committed
        on its own, so a bad local server URL still saved the fields before it.
        """
        if is_databricks_app() and experiment_name is not None:
            raise ValueError(
                "Hosted trace destinations are managed by the installation"
            )
        local_uri = (
            self._validated_local_tracking_uri(local_tracking_uri)
            if local_tracking_uri is not None
            else None
        )

        if enabled is not None:
            await self.repo.set_enabled(enabled=enabled, group_id=self.group_id)
        if evaluation_enabled is not None:
            await self.repo.set_evaluation_enabled(
                enabled=evaluation_enabled, group_id=self.group_id
            )
        if experiment_name is not None:
            await self.repo.set_experiment_name(experiment_name, group_id=self.group_id)
        if evaluation_judge_model is not None:
            await self.repo.set_evaluation_judge_model(
                evaluation_judge_model, group_id=self.group_id
            )
        if advanced:
            await self.repo.set_advanced(advanced, group_id=self.group_id)
        if local_uri is not None:
            await self.repo.set_local_tracking_uri(
                local_uri or None, group_id=self.group_id
            )
        # The service is the transaction boundary. Commit HERE, before the
        # provisioning below: it makes network calls (Databricks / the local
        # server) that can take seconds, and on SQLite's shared connection an
        # uncommitted write held across them blocks every other writer and can
        # be discarded by another request's rollback (services/CLAUDE.md).
        await self.session.commit()
        if enabled is not None:
            self._invalidate_parent_setup()

        # Provision the destination when tracing is enabled or renamed, so the
        # first run can use it. Hosted apps use their volume's namespace and
        # existing schema permissions; no experiment resource is required.
        if experiment_name is not None or enabled is True or local_uri:
            await self._ensure_experiment_created()
        return await self.get_settings()

    async def _ensure_experiment_created(self) -> None:
        """Create the configured experiment on Databricks (create-if-missing).

        No-op when Databricks is not configured (local/OSS backends create the
        experiment lazily). Reuses the SPN/PAT auth
        from :meth:`_setup_mlflow_auth`; the blocking create runs in a thread.
        """
        import asyncio

        workspace_url = await self._configured_workspace_url()
        if not workspace_url:
            await self._ensure_local_experiment()
            return

        auth = await self._setup_mlflow_auth()
        if not auth:
            logger.warning(
                "[MLflowService] Could not authenticate to create the experiment; "
                "it will be created on the first traced run instead."
            )
            return

        # Create the SAME experiment the tracer/judges/GEPA use (incl. the -uc
        # suffix on Databricks) so the admin attaches the one traces land in.
        exp_path = await self.configured_crew_traces_experiment()
        # Create WITH UC trace storage so the UC-only charts unlock and MLflow
        # doesn't refuse to add UC storage to this experiment later.
        uc_catalog, uc_schema, warehouse_id = await self._get_uc_trace_config()
        try:
            from src.services.mlflow.experiment_setup import (
                create_databricks_experiment,
            )

            result = await asyncio.to_thread(
                lambda: create_databricks_experiment(
                    auth,
                    exp_path,
                    uc_catalog=uc_catalog,
                    uc_schema=uc_schema,
                    warehouse_id=warehouse_id,
                )
            )
            logger.info(
                f"[MLflowService] Ensured experiment {exp_path} "
                f"(id={result.get('experiment_id')})"
            )
        except Exception as exc:  # noqa: BLE001 — saving the name must still succeed
            logger.warning(
                f"[MLflowService] Could not create experiment {exp_path}: {exc}"
            )

    async def _ensure_local_experiment(self) -> None:
        """Create (or restore, if it was deleted) the local server's experiment,
        so it shows up in the MLflow UI as soon as tracing is enabled."""
        import asyncio

        from src.services.mlflow import local

        uri = await self.configured_local_uri()
        if not uri:
            return
        name = await self.configured_crew_traces_experiment()
        try:
            if await asyncio.to_thread(local.is_reachable, uri):
                await asyncio.to_thread(local.ensure_experiment, uri, name)
        except Exception as exc:  # noqa: BLE001 — saving settings must succeed
            logger.warning(
                "[MLflowService] Could not ensure local experiment %s: %s", name, exc
            )

    async def configured_local_uri(self) -> Optional[str]:
        """The local MLflow server this workspace traces to, or None.

        Configuration → MLflow (it replaced MCP_SERVER_ENABLED +
        MLFLOW_TRACKING_URI at launch). Never inside Databricks Apps, where the
        app's own container is not a place to look for an MLflow server.
        """
        from src.services.mlflow import local

        if is_databricks_app():
            return None
        return local.local_tracking_uri(
            await self.repo.get_local_tracking_uri(group_id=self.group_id)
        )

    @staticmethod
    def _validated_local_tracking_uri(uri: str) -> str:
        """``uri`` normalized for storage ("" clears it), or ValueError.

        Validation only — nothing is written — so :meth:`update_settings` can
        reject a bad value before touching any other field.
        """
        from src.services.mlflow import local

        value = uri.strip()
        if not value:
            return ""
        if is_databricks_app():
            raise ValueError("A local MLflow server cannot be used in Databricks Apps")
        return local.validate_local_tracking_uri(value)

    async def configured_judge_model(self) -> Optional[str]:
        """The workspace's judge model key, or None when there is none.

        Configuration → MLflow's judge first; inside Databricks Apps the
        installed default model (the serving endpoint the app is granted) next,
        so a judge never falls back to an endpoint the app cannot query. Also the
        default judge for prompt optimization (the Optimize dialog can override).
        """
        configured = await self.repo.get_evaluation_judge_model(group_id=self.group_id)
        if configured:
            return configured
        installed = DatabricksAppInstallation.from_env()
        return installed.default_model or None if installed.hosted else None

    async def advanced_settings(self) -> Dict[str, int]:
        """Advanced MLflow settings with the built-in defaults filled in."""
        stored = await self.repo.get_advanced(group_id=self.group_id)
        return {
            "evaluation_max_rows": stored.get("evaluation_max_rows")
            or DEFAULT_EVALUATION_MAX_ROWS,
            "optimization_judge_samples": stored.get("optimization_judge_samples")
            or DEFAULT_OPTIMIZATION_JUDGE_SAMPLES,
        }

    async def configured_crew_traces_experiment(self) -> str:
        """The experiment crew traces, judges, GEPA runs, and eval all pin.

        THE single source of truth. The name comes from the MLflow configuration
        (Configuration.tsx) resolved via ``local.local_experiment_name``, and —
        crucially on Databricks — carries the SAME ``-uc`` suffix the OTel tracer
        applies (``otel_tracing.mlflow_setup.uc_experiment_name``). Without that
        suffix, crew-execution traces land in ``<base>-uc`` while judges/GEPA
        watched ``<base>``: two experiments for one teamspace (the exact bug this
        unifies). A UC trace destination permanently refuses to link to an
        experiment that already holds non-UC traces, which is why the tracer uses
        the dedicated ``-uc`` name and everyone else must match it.

        Falls back to the per-teamspace default when nothing is configured. NOT
        the old hardcoded ``/Shared/kasal-crew-execution-traces``.
        """
        installation = DatabricksAppInstallation.from_env()
        if installation.hosted and installation.output_volume:
            return installation.experiment_name(self.group_id)

        from src.services.mlflow import local

        experiment_name = await self.repo.get_experiment_name(group_id=self.group_id)
        teamspace = await self._teamspace_name()
        name = local.local_experiment_name(experiment_name, teamspace)
        # On Databricks the tracer writes to the dedicated -uc experiment under
        # /Shared/; match it so judges/GEPA/eval see the same traces. A local
        # server uses the plain name the tracer uses — "/Shared/" is a
        # Databricks workspace path, and on a local server it made judges and
        # GEPA watch a different experiment from the one traces land in.
        if await self._configured_workspace_url():
            from src.services.otel_tracing.mlflow_setup import uc_experiment_name

            return uc_experiment_name(f"/Shared/{name}")
        return name

    async def _get_uc_trace_config(self) -> tuple:
        """(catalog, schema, warehouse_id) from the Databricks config, for
        creating an experiment WITH UC trace storage.

        A plain experiment (no trace_location) leaves the UC-only charts locked
        and MLflow then permanently refuses to attach UC storage to that name, so
        every create path resolves these together. Returns ``(None, None, None)``
        on any failure — the caller falls back to a plain experiment.
        """
        try:
            from src.services.databricks.workspace.service import DatabricksService

            db_config = await DatabricksService(
                self.session, group_id=self.group_id
            ).get_databricks_config()
            if not db_config:
                return (None, None, None)
            if is_databricks_app() and db_config.resource_error:
                raise RuntimeError(db_config.resource_error)
            # schema field is `db_schema` (aliased "schema"); reading "schema"
            # returns BaseModel.schema (a method) -> MLflow error.
            return (
                getattr(db_config, "catalog", None),
                getattr(db_config, "db_schema", None),
                getattr(db_config, "warehouse_id", None),
            )
        except Exception as cfg_err:  # plain experiment is the fallback
            if is_databricks_app():
                raise
            logger.debug(
                f"[MLflowService] Could not read UC config for experiment: {cfg_err}"
            )
            return (None, None, None)

    async def _trace_id_for(self, job_id: Optional[str]) -> Optional[str]:
        """The MLflow trace id recorded for a job, if any."""
        if not job_id:
            return None
        try:
            exec_obj = await self.execution_service.get_run_by_job_id(
                job_id, group_ids=[self.group_id]
            )
        except Exception as e:  # noqa: BLE001 — a deep link must never raise
            logger.warning(
                f"[MLflowService] Failed to get trace ID for job {job_id}: {e}"
            )
            return None
        value = getattr(exec_obj, "mlflow_trace_id", None) if exec_obj else None
        return str(value) if value else None

    def _local_deeplink(
        self,
        trace_id: Optional[str],
        teamspace: Optional[str] = None,
        uri: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Deep link into the local MLflow UI. Runs in a thread — it does I/O."""
        from src.services.mlflow import local

        if not uri:
            return {
                "url": None,
                "experiment_id": "",
                "trace_id": trace_id,
                "workspace_url": None,
                "workspace_id": None,
                "message": (
                    "No MLflow backend is configured. Set a Databricks workspace, "
                    "or a local MLflow server in Configuration → MLflow."
                ),
            }

        name = local.local_experiment_name(teamspace=teamspace)
        exp_id = local.experiment_id(uri, name)
        return {
            "url": local.traces_url(uri, exp_id, trace_id),
            "experiment_id": exp_id,
            "trace_id": trace_id,
            # Named workspace_* for response-shape compatibility with the
            # Databricks branch: the frontend reads `url` and ignores the rest,
            # and diverging the shape by backend would give it a reason not to.
            "workspace_url": uri,
            "workspace_id": None,
        }

    async def _teamspace_name(self) -> Optional[str]:
        """The group's display name, which the default experiment is named for.

        The NAME rather than the id: it is what a person reads in the MLflow UI,
        and ``user_dev_localhost`` tells them less than "Acme Corporation" does.
        Falls back to None (and so to a slugless default) rather than raising —
        an experiment name must never be the thing that fails a run.
        """
        try:
            from src.services.groups.groups import GroupService

            # Groups are GroupService's domain.
            name = await GroupService(self.session).get_group_name(self.group_id)
            # Fall back to the group ID when no row names it. A synthetic
            # teamspace (the dev "user_dev_localhost", an auto-created group)
            # has no `groups` entry, and naming its experiment after the id it
            # DOES have beats the anonymous "kasal-traces" — one experiment
            # shared by every unnamed teamspace is exactly the collision the
            # per-teamspace default exists to avoid.
            return name or self.group_id
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[MLflowService] Could not resolve teamspace name: {exc}")
            return self.group_id

    async def _configured_workspace_url(self) -> Optional[str]:
        """The workspace URL, or None when Databricks is not configured.

        Deliberately reads the STORED configuration rather than the auth chain:
        the auth chain falls back to ambient environment variables, which on a
        developer machine can report a workspace nobody configured and would
        route tracing away from the local server.
        """
        try:
            from src.services.databricks.workspace.service import DatabricksService

            cfg = await DatabricksService(
                self.session, group_id=self.group_id
            ).get_databricks_config()
        except Exception as exc:  # noqa: BLE001 — absence is a normal dev state
            logger.debug(f"[MLflowService] No Databricks configuration: {exc}")
            return None
        url = (getattr(cfg, "workspace_url", "") or "").strip() if cfg else ""
        if not url:
            return None
        if not url.startswith("http"):
            url = f"https://{url}"
        return url.rstrip("/")

    async def _setup_mlflow_auth(self) -> Optional[Any]:
        """
        Setup MLflow authentication using SPN → PAT priority (matching Lakebase pattern).

        MLflow runs as a service-level operation (experiment tracking, tracing,
        evaluation) and does not need OBO tokens.  OBO tokens frequently lack
        MLflow scopes, causing unnecessary fallback retries.

        Authentication priority:
          1. SPN (Service Principal) — via DATABRICKS_CLIENT_ID + SECRET + HOST env vars
          2. PAT (Personal Access Token) — via get_auth_context(user_token=None)

        Returns:
            AuthContext if authentication was successful, None otherwise
        """
        import os

        try:
            # 1. Try SPN first via environment variables (preferred for deployed apps)
            client_id = os.environ.get("DATABRICKS_CLIENT_ID")
            client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET")
            host = os.environ.get("DATABRICKS_HOST")

            if client_id and client_secret and host:
                from src.services.mlflow.sp_auth import derive_sp_bearer
                from src.utils.databricks_auth import AuthContext

                # Shared derivation (mlflow/sp_auth.py) — the single, correct
                # implementation for the whole app. Returns None on any failure,
                # so we fall through to PAT.
                spn_token = await asyncio.to_thread(
                    derive_sp_bearer, host, client_id, client_secret
                )
                if spn_token:
                    workspace_url = host.rstrip("/")
                    if not workspace_url.startswith("http"):
                        workspace_url = f"https://{workspace_url}"
                    logger.info(
                        "[MLflowService] MLflow authentication configured using service_principal"
                    )
                    return AuthContext(
                        token=spn_token,
                        workspace_url=workspace_url,
                        auth_method="service_principal",
                    )
                logger.warning(
                    "[MLflowService] SPN auth unavailable, falling back to PAT"
                )

            # 2. Fall back to PAT via unified auth chain (skips OBO)
            from src.utils.databricks_auth import get_auth_context

            auth = await get_auth_context(user_token=None)

            if not auth or not auth.workspace_url:
                logger.error("[MLflowService] No authentication available for MLflow")
                return None

            logger.info(
                f"[MLflowService] MLflow authentication configured using {auth.auth_method}"
            )
            return auth

        except Exception as e:
            logger.error(f"[MLflowService] Failed to setup MLflow authentication: {e}")
            return None

    async def get_experiment_info(self) -> Dict[str, Any]:
        """{experiment_id, experiment_name} for crew traces; raises on auth or
        resolution failure."""
        import asyncio

        from src.services.mlflow.experiment_setup import create_databricks_experiment

        # Setup authentication first
        auth = await self._setup_mlflow_auth()
        if not auth:
            raise RuntimeError(
                "Failed to configure MLflow authentication. Please configure Databricks credentials."
            )

        # Resolve the SAME experiment the tracer/judges/GEPA use (the -uc name on
        # Databricks) via the single authority — NOT the old hardcoded getenv,
        # which resolved a different experiment. Pass the UC catalog/schema/
        # warehouse so create-if-missing links UC trace storage (a plain create
        # here would poison the name for UC tracing).
        exp_name = await self.configured_crew_traces_experiment()
        uc_catalog, uc_schema, warehouse_id = await self._get_uc_trace_config()
        try:
            # create-if-missing, in a thread (MLflow calls block); same auth
            # env-swap the settings-save path uses.
            result = await asyncio.to_thread(
                lambda: create_databricks_experiment(
                    auth,
                    exp_name,
                    uc_catalog=uc_catalog,
                    uc_schema=uc_schema,
                    warehouse_id=warehouse_id,
                )
            )

            if not result.get("experiment_id"):
                raise RuntimeError("Failed to resolve MLflow experiment ID")

            return result

        except Exception as e:
            logger.error(f"[MLflowService] Failed to get experiment info: {e}")
            raise

    async def get_trace_deeplink(self, job_id: Optional[str] = None) -> Dict[str, Any]:
        """
        Build a deep link to MLflow traces UI, optionally for a specific job execution.

        Args:
            job_id: Optional job ID to link to specific trace

        Returns:
            Dict with url, experiment_id, trace_id, workspace_url, workspace_id
        """
        import asyncio

        from src.utils.databricks_auth import get_auth_context

        # Local backend FIRST: when no Databricks workspace is configured, every
        # step below resolves to nothing and this returned {"url": null,
        # "message": "please configure Databricks credentials"} — which the UI
        # turns into an href of "#", so clicking the MLflow Trace button did
        # nothing at all. A dev machine tracing to a local server has a perfectly
        # good link; it was simply never built.
        configured_url = await self._configured_workspace_url()
        if not configured_url:
            trace_id = await self._trace_id_for(job_id)
            teamspace = await self._teamspace_name()
            return await asyncio.to_thread(
                self._local_deeplink,
                trace_id,
                teamspace,
                await self.configured_local_uri(),
            )

        workspace_url, workspace_id, auth = "", None, None
        try:
            auth = await get_auth_context(user_token=None)
            workspace_url, workspace_id = auth_workspace(auth)
        except Exception as e:
            logger.warning("[MLflowService] Failed to get auth context: %s", e)
        # The auth chain can come back without a URL; the teamspace's stored
        # configuration (read above, scoped to this group) still has one.
        workspace_url = workspace_url or configured_url

        execution = None
        if job_id:
            execution = await self.execution_service.get_run_by_job_id(
                job_id, group_ids=[self.group_id]
            )
        experiment_id = await self._trace_experiment_id(auth, execution)
        return trace_deeplink(
            workspace_url, workspace_id, experiment_id, run_trace_id(execution)
        )

    async def _trace_experiment_id(
        self, auth: Optional[AuthContext], execution: object
    ) -> str:
        """The id of the experiment the run's traces landed in, or "".

        The name comes from the run, else the single authority that applies the
        -uc suffix on Databricks, so the link opens the experiment traces were
        written to (not a hardcoded /Shared/kasal-crew-execution-traces).
        """
        if not auth:
            logger.warning(
                "[MLflowService] No auth available, cannot resolve experiment ID"
            )
            return ""
        saved_name = getattr(execution, "mlflow_experiment_name", None)
        exp_name = (
            saved_name
            if isinstance(saved_name, str) and saved_name
            else await self.configured_crew_traces_experiment()
        )
        return await asyncio.to_thread(_experiment_id_by_name, auth, exp_name)

    async def _resolve_judge_model(
        self, configured_judge_model: Optional[str] = None
    ) -> str:
        """
        Resolve the judge model using the model configuration system.
        This ensures proper provider prefixing and authentication setup.

        Args:
            configured_judge_model: Optional configured judge model key

        Returns:
            Properly formatted model name for LiteLLM (e.g., "databricks/databricks-claude-sonnet-4-5")
        """
        # Configuration → MLflow judge, else the installed default model
        if not configured_judge_model:
            configured_judge_model = await self.configured_judge_model()

        # Default to databricks-claude-sonnet-4-5 if nothing configured
        if not configured_judge_model:
            configured_judge_model = "databricks-claude-sonnet-4-5"
            logger.info(
                f"[MLflowService] Using default judge model: {configured_judge_model}"
            )
        else:
            logger.info(
                f"[MLflowService] Using configured judge model: {configured_judge_model}"
            )

        # Clean up the model key - remove any provider prefixes or URI schemes
        model_key = configured_judge_model
        if "://" in model_key:
            # Remove URI schemes like "endpoints://" or "databricks://"
            model_key = model_key.split("://", 1)[1]
        if "/" in model_key and not model_key.startswith("databricks/"):
            # Remove provider prefixes except for the final databricks/ prefix we'll add
            parts = model_key.split("/")
            model_key = parts[-1]

        try:
            # Get model configuration to determine provider
            model_config = await self.model_config_service.get_model_config(model_key)
            provider = model_config.get("provider", "").lower()

            # Format model name according to provider requirements
            if provider == "databricks":
                # For Databricks models, LiteLLM requires the databricks/ prefix
                if not model_key.startswith("databricks/"):
                    formatted_model = f"databricks/{model_key}"
                else:
                    formatted_model = model_key
                logger.info(
                    f"[MLflowService] Resolved Databricks judge model: {formatted_model}"
                )
                return formatted_model
            else:
                # For other providers, use the model key as-is or with appropriate prefix
                logger.info(
                    f"[MLflowService] Resolved {provider} judge model: {model_key}"
                )
                return model_key

        except Exception as e:
            logger.warning(
                f"[MLflowService] Could not resolve model config for {model_key}: {e}"
            )
            # Fallback: assume it's a Databricks model and add prefix if needed
            if not model_key.startswith("databricks/"):
                fallback_model = f"databricks/{model_key}"
            else:
                fallback_model = model_key
            logger.info(
                f"[MLflowService] Using fallback judge model format: {fallback_model}"
            )
            return fallback_model

    async def trigger_evaluation(
        self, job_id: str, group_context: Optional[GroupContext] = None
    ) -> Dict[str, Any]:
        """
        MLflow 3.x-style evaluation for agent runs leveraging existing traces where possible.
        - Builds a minimal evaluation dataset from the recorded execution (and traces if available)
        - Runs mlflow.genai.evaluate with the built-in judges, called through
          LLMManager under ``group_context`` (see ``evaluation_judges``)
        - Returns the evaluation run metadata for deep-linking in the UI
        """
        logger.info(
            f"Triggering MLflow evaluation for job_id={job_id}, group_id={self.group_id}"
        )

        # Check toggle
        if not await self.is_evaluation_enabled():
            raise RuntimeError("MLflow evaluation is disabled for this workspace")

        # Load execution by job_id (respect group isolation if provided)
        exec_obj = await self.execution_service.get_run_by_job_id(
            job_id=job_id,
            group_ids=[self.group_id] if self.group_id else None,
        )
        if not exec_obj:
            raise RuntimeError(f"No execution found for job_id={job_id}")

        from src.services.mlflow.evaluation_judges import (
            current_judge_route,
            resolve_judge_model,
        )

        # Resolve judge model using the model configuration system
        configured_judge = await self.configured_judge_model()
        judge_model_route = await self._resolve_judge_model(configured_judge)
        judge_model = await resolve_judge_model(
            configured_judge, self.model_config_service
        )
        auth_context = await self._evaluation_auth(judge_model_route)

        # Create evaluation runner with extracted parameters
        from src.services.mlflow.evaluation_runner import MLflowEvaluationRunner

        runner = MLflowEvaluationRunner(
            exec_obj=exec_obj,
            job_id=job_id,
            # From the execution record: the fallback when traces are unavailable.
            inputs_text=evaluation_input_text(exec_obj.inputs or {}),
            prediction_text=evaluation_prediction_text(exec_obj.result),
            judge_model_route=judge_model_route,
            judge_model_defaulted=judge_model_route.endswith(
                "databricks-claude-sonnet-4-5"
            ),
            # Evaluate against the SAME experiment tracing/GEPA use — the
            # configured name (Configuration.tsx), not a hardcoded default.
            experiment_name=await self.configured_crew_traces_experiment(),
            max_rows=(await self.advanced_settings())["evaluation_max_rows"],
            judge_model=judge_model,
            judge_route=current_judge_route(group_context, self.group_id),
        )

        # Create evaluation run in background thread
        info = await asyncio.to_thread(runner.create_run, auth_context)
        _schedule_evaluation_completion(runner, info, auth_context, job_id)
        await self._store_evaluation_run_id(job_id, info)
        return info

    async def _evaluation_auth(self, judge_model_route: str) -> Optional[AuthContext]:
        """The auth a Databricks-served judge is called with; None for others.

        PAT/SPN, never OBO, to avoid scope issues (as the crew subprocess does).
        """
        if not judge_model_route.startswith("databricks/"):
            return None
        from src.utils.databricks_auth import get_auth_context
        from src.utils.user_context import UserContext

        # UserContext is a contextvar: set the group explicitly so
        # get_auth_context() finds this group's credential.
        if self.group_id:
            UserContext.set_group_context(
                GroupContext(
                    group_ids=[self.group_id], group_email=None, access_token=None
                )
            )
            logger.info(
                "[MLflowService] Set UserContext with group_id=%s for PAT lookup",
                self.group_id,
            )
        auth_context = await get_auth_context(user_token=None)
        if not auth_context:
            raise RuntimeError(
                "Failed to configure authentication for MLflow evaluation"
            )
        return auth_context

    async def _store_evaluation_run_id(self, job_id: str, info: Dict[str, Any]) -> None:
        """Record the evaluation run on the execution, so the UI can link to it."""
        try:
            from src.services.execution.status import ExecutionStatusService

            evaluation_run_id = info.get("run_id")
            if not evaluation_run_id:
                return
            stored = await ExecutionStatusService.update_mlflow_evaluation_run_id(
                session=self.session,
                job_id=job_id,
                evaluation_run_id=evaluation_run_id,
            )
        except Exception as e:
            logger.warning(
                "[MLflowService] Failed to persist evaluation_run_id for job_id=%s: %s",
                job_id,
                e,
            )
            return
        if stored:
            logger.info(
                "[MLflowService] Stored evaluation run ID %s for job_id=%s",
                evaluation_run_id,
                job_id,
            )
        else:
            logger.warning(
                "[MLflowService] Failed to store evaluation run ID for job_id=%s",
                job_id,
            )


#: Evaluations completing in the background. The loop keeps only a weak
#: reference to a task, so an unreferenced one can be collected mid-run.
_PENDING_EVALUATIONS: "set[asyncio.Task[None]]" = set()


def _experiment_id_by_name(auth_context: AuthContext, experiment_name: str) -> str:
    """The id of a Databricks MLflow experiment, or "" (blocking; run in a thread)."""
    import mlflow

    from src.services.mlflow.sp_auth import single_auth_env

    try:
        # Scoped single-method auth (sp_auth; no env writes) so MLflow's SDK
        # client doesn't hit "oauth and pat".
        with single_auth_env(host=auth_context.workspace_url, token=auth_context.token):
            mlflow.set_tracking_uri("databricks")
            exp = mlflow.get_experiment_by_name(experiment_name)
            return str(getattr(exp, "experiment_id", "")) if exp else ""
    except Exception as e:
        logger.warning("[MLflowService] Failed to get experiment ID: %s", e)
        return ""


def _schedule_evaluation_completion(
    runner: "MLflowEvaluationRunner",
    info: Dict[str, Any],
    auth_context: Optional[AuthContext],
    job_id: str,
) -> None:
    """Log the evaluation's metrics in the background once its run exists."""
    if not isinstance(info, dict):
        return
    logger.info(
        "[MLflowService] MLflow evaluation run created for job_id=%s: "
        "experiment_id=%s, run_id=%s",
        job_id,
        info.get("experiment_id"),
        info.get("run_id"),
    )
    run_id = info.get("run_id")
    if not run_id:
        return
    try:
        task = asyncio.create_task(
            asyncio.to_thread(runner.complete_evaluation, run_id, auth_context)
        )
    except RuntimeError as exc:  # no running loop
        logger.warning("[MLflowService] Evaluation not scheduled: %s", exc)
        return
    _PENDING_EVALUATIONS.add(task)
    task.add_done_callback(_PENDING_EVALUATIONS.discard)
