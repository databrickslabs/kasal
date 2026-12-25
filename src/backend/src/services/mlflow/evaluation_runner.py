"""
MLflow Evaluation Runner

Handles the creation and execution of MLflow evaluation runs for agent workflows.
Extracted from MLflowService.trigger_evaluation() to reduce file complexity.

This module contains:
- MLflowEvaluationRunner: Main class for managing evaluation runs
- The record shaping lives in ``evaluation_records`` (pure helpers)
"""

import contextlib
import os
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple, cast

from src.core.logger import LoggerManager
from src.services.mlflow.evaluation_records import (
    enriched_record,
    has_request_json,
    records_from_frame,
    trace_row_record,
)

if TYPE_CHECKING:
    import pandas as pd

    from src.services.prompt_optimization.builtin_judges.bridge import JudgeRoute

logger = LoggerManager.get_instance().system


def _metric_name(col: object) -> str:
    """A metric key from a judge column name (slashes and spaces become underscores)."""
    return str(col).replace("/", "_").replace(" ", "_").lower()


class MLflowEvaluationRunner:
    """
    Manages MLflow evaluation run creation and execution.

    Responsibilities:
    - Create MLflow evaluation runs
    - Build evaluation datasets from execution history and traces
    - Configure and run GenAI scorers
    """

    def __init__(
        self,
        exec_obj: Any,
        job_id: str,
        inputs_text: str,
        prediction_text: Optional[str],
        judge_model_route: str,
        judge_model_defaulted: bool,
        experiment_name: Optional[str] = None,
        max_rows: int = 200,
        judge_model: Optional[str] = None,
        judge_route: Optional["JudgeRoute"] = None,
    ):
        """
        Initialize evaluation runner.

        Args:
            exec_obj: Execution history object
            job_id: Job ID for this evaluation
            inputs_text: Input text extracted from execution
            prediction_text: Prediction text extracted from execution
            judge_model_route: Judge model route (e.g., "databricks/databricks-claude-sonnet-4-5")
            judge_model_defaulted: Whether judge model is using default value
            experiment_name: The crew-traces experiment to evaluate against,
                resolved from the MLflow configuration (Configuration.tsx) by the
                async caller — the source of truth. Without one, the
                per-teamspace fallback (``fallback_trace_experiment``).
            max_rows: Most trace rows to score (Configuration → MLflow → Advanced).
            judge_model: The Kasal model key the built-in judges call through
                LLMManager (``evaluation_judges``); None skips the judges.
            judge_route: The event loop, group and user those calls run under.
        """
        self.exec_obj = exec_obj
        self.job_id = job_id
        self.inputs_text = inputs_text
        self.prediction_text = prediction_text
        self.judge_model_route = judge_model_route
        self.judge_model_defaulted = judge_model_defaulted
        self.experiment_name = experiment_name
        self.max_rows = max_rows
        self.judge_model = judge_model
        self.judge_route = judge_route

    def create_run(self, auth_ctx: Optional[Any]) -> Dict[str, Any]:
        """
        Create MLflow evaluation run (sync, runs in thread).

        Args:
            auth_ctx: Authentication context for MLflow operations

        Returns:
            Dict with experiment_id, experiment_name, run_id
        """
        import mlflow
        import pandas as pd

        # Set up environment variables within thread context only
        old_env = self._save_environment_vars()

        try:
            if auth_ctx:
                self._set_environment_vars(auth_ctx)

            # Ensure Databricks tracking and target experiments. The configured
            # experiment (Configuration.tsx) is the source of truth; env/default
            # only when the caller supplied nothing.
            mlflow.set_tracking_uri("databricks")
            eval_exp_name = self._experiment()

            mlflow.set_experiment(eval_exp_name)

            # Discover related traces and build evaluation dataset
            related_trace_ids, records = self._discover_traces_and_build_dataset(
                auth_ctx
            )

            # Fallback to single-record dataset if trace-derived dataset is empty
            if not records:
                records = [
                    {
                        "messages": self.inputs_text or "",
                        "predictions": self.prediction_text or "",
                    }
                ]

            eval_df = pd.DataFrame.from_records(records)
            logger.info(
                f"[MLflowEvaluationRunner] Built evaluation dataset for job_id={self.job_id}: "
                f"rows={len(eval_df)}, columns={list(eval_df.columns)}"
            )

            # Create evaluation run
            mlflow.set_experiment(eval_exp_name)
            with mlflow.start_run(run_name=f"evaluation-{self.job_id}") as run:
                run_id = run.info.run_id
                logger.info(
                    f"[MLflowEvaluationRunner] Started evaluation run: "
                    f"experiment='{eval_exp_name}', run_id={run_id}, job_id={self.job_id}"
                )

                # Log parameters and linkage
                self._log_run_parameters(related_trace_ids)

                # Log baseline metrics
                self._log_baseline_metrics(eval_df)

                # Log raw inputs/predictions as artifacts
                self._log_artifacts()

                # Register dataset as MLflow input
                try:
                    ds = mlflow.data.from_pandas(  # type: ignore[attr-defined]  # lazy re-export
                        df=eval_df,
                        name="agent_eval_dataset",
                        predictions="predictions",
                    )
                    mlflow.log_input(dataset=ds)
                except Exception as exc:
                    logger.debug("Could not log eval input dataset: %s", exc)

                return {
                    "experiment_id": str(
                        cast(Any, getattr(run, "info", object())).experiment_id
                        if hasattr(getattr(run, "info", object()), "experiment_id")
                        else ""
                    ),
                    "experiment_name": eval_exp_name,
                    "run_id": run_id,
                }

        finally:
            self._restore_environment_vars(old_env, auth_ctx)

    def _discover_traces_and_build_dataset(
        self,
        auth_ctx: Optional[Any],
    ) -> tuple[List[str], List[Dict[str, Any]]]:
        """
        Discover related MLflow traces and build evaluation dataset from them.

        Args:
            auth_ctx: Authentication context

        Returns:
            Tuple of (related_trace_ids, records)
        """
        import mlflow

        related_trace_ids: List[str] = []
        records: List[Dict[str, Any]] = []

        # First, try to get trace ID from execution history
        stored_trace_id = None
        try:
            stored_trace_id = getattr(self.exec_obj, "mlflow_trace_id", None)
            if stored_trace_id:
                logger.info(
                    f"[MLflowEvaluationRunner] Found stored trace ID: {stored_trace_id}"
                )
                related_trace_ids = [stored_trace_id]
        except Exception as e:
            logger.warning(
                f"[MLflowEvaluationRunner] Could not retrieve stored trace ID: {e}"
            )

        # If no stored trace ID, search for traces
        if not stored_trace_id:
            logger.info(
                "[MLflowEvaluationRunner] No stored trace ID, searching by execution_id"
            )
            try:
                search_traces = getattr(mlflow, "search_traces", None)
                if callable(search_traces):
                    traces_exp_name = self._experiment()

                    traces_exp = mlflow.get_experiment_by_name(traces_exp_name)

                    traces_exp_id = (
                        str(getattr(traces_exp, "experiment_id", ""))
                        if traces_exp
                        else ""
                    )
                    df = (
                        search_traces(experiment_ids=[traces_exp_id])
                        if traces_exp_id
                        else search_traces()
                    )

                    # Filter and build records from traces
                    if df is not None and len(df) > 0:
                        related_trace_ids, records = self._extract_records_from_traces(
                            df
                        )

            except Exception as e:
                logger.warning(f"[MLflowEvaluationRunner] Failed to search traces: {e}")

        return related_trace_ids, records

    def _extract_records_from_traces(
        self, df: Any
    ) -> tuple[List[str], List[Dict[str, Any]]]:
        """Extract evaluation records from trace dataframe."""
        related_trace_ids: List[str] = []
        records: List[Dict[str, Any]] = []

        df_sel = df
        if "attributes" in df.columns:
            try:
                mask = df["attributes"].apply(
                    lambda attrs: isinstance(attrs, dict)
                    and (
                        attrs.get("execution_id") == getattr(self.exec_obj, "id", None)
                        or attrs.get("execution_id") == self.job_id
                    )
                )
                df_sel = df.loc[mask]
                related_trace_ids = [
                    str(x) for x in df_sel.get("trace_id", []).tolist()
                ]
            except Exception as exc:
                logger.debug("Could not collect related trace ids: %s", exc)

        # Build records from trace rows
        try:
            for _, r in df_sel.head(self.max_rows).iterrows():
                rec = trace_row_record(r)
                if rec is not None:
                    records.append(rec)
        except Exception as e:
            logger.warning("[MLflowEvaluationRunner] Failed to extract records: %s", e)

        return related_trace_ids, records

    def _log_run_parameters(self, related_trace_ids: List[str]) -> None:
        """Log parameters for the evaluation run."""
        import mlflow

        try:
            mlflow.log_params(
                {
                    "job_id": self.job_id,
                    "group_id": getattr(self.exec_obj, "group_id", ""),
                    "status": getattr(self.exec_obj, "status", ""),
                    "related_trace_ids": (
                        ",".join(related_trace_ids) if related_trace_ids else ""
                    ),
                    "judge_model_configured": bool(self.judge_model_route),
                    "judge_model_route": str(self.judge_model_route or ""),
                    "judge_model_defaulted": bool(self.judge_model_defaulted),
                }
            )
        except Exception as e:
            logger.warning(f"[MLflowEvaluationRunner] Failed to log parameters: {e}")

    def _log_baseline_metrics(self, eval_df: Any) -> None:
        """Log simple baseline metrics."""
        import mlflow

        try:
            preds = (
                eval_df["predictions"].tolist()
                if "predictions" in eval_df.columns
                else []
            )
            msgs = eval_df["messages"].tolist() if "messages" in eval_df.columns else []

            # Prediction length metrics
            pred_lengths = [len(str(x)) for x in preds]
            if pred_lengths:
                mlflow.log_metric(
                    "prediction_length_mean",
                    float(sum(pred_lengths) / len(pred_lengths)),
                )
                mlflow.log_metric("prediction_length_max", float(max(pred_lengths)))

            # Word count metrics
            def _wc(s: Any) -> float:
                try:
                    return float(len(str(s).split()))
                except Exception:
                    return 0.0

            pred_wc = [_wc(p) for p in preds]
            msg_wc = [_wc(m) for m in msgs]

            if pred_wc:
                mlflow.log_metric(
                    "prediction_word_count_mean", float(sum(pred_wc) / len(pred_wc))
                )
            if msg_wc:
                mlflow.log_metric(
                    "input_word_count_mean", float(sum(msg_wc) / len(msg_wc))
                )

            # Jaccard overlap between input and prediction words
            try:
                overlaps = []
                for m, p in zip(msgs, preds, strict=False):
                    ms = set(str(m).lower().split())
                    ps = set(str(p).lower().split())
                    inter = len(ms & ps)
                    union = max(len(ms | ps), 1)
                    overlaps.append(float(inter) / float(union))
                if overlaps:
                    mlflow.log_metric(
                        "overlap_jaccard_mean", float(sum(overlaps) / len(overlaps))
                    )
            except Exception as exc:
                logger.debug("Could not log overlap metric: %s", exc)

        except Exception as e:
            logger.warning(
                f"[MLflowEvaluationRunner] Failed to log baseline metrics: {e}"
            )

    def _log_artifacts(self) -> None:
        """Log raw inputs and predictions as artifacts."""
        import mlflow

        try:
            mlflow.log_text(self.inputs_text or "", artifact_file="inputs.txt")
        except Exception as exc:
            logger.debug("Could not log inputs artifact: %s", exc)

        try:
            mlflow.log_text(self.prediction_text or "", artifact_file="prediction.txt")
        except Exception as exc:
            logger.debug("Could not log prediction artifact: %s", exc)

    def _experiment(self) -> str:
        """The configured experiment, else the per-teamspace fallback.

        Never the old shared ``/Shared/kasal-crew-execution-traces``: it was
        readable by every workspace user and shared by every teamspace.
        """
        from src.utils.databricks_app import fallback_trace_experiment

        name = self.experiment_name or fallback_trace_experiment(
            getattr(self.exec_obj, "group_id", None)
        )
        if not name:
            raise ValueError(
                "No MLflow experiment is configured for this teamspace: set one "
                "in Configuration -> MLflow"
            )
        return name

    #: Non-secret endpoint URLs the judge path reads from the environment.
    _URL_ENV_KEYS = (
        "DATABRICKS_BASE_URL",
        "DATABRICKS_API_BASE",
        "DATABRICKS_ENDPOINT",
    )

    def _save_environment_vars(self) -> Dict[str, Optional[str]]:
        """Save the (non-secret) endpoint URL variables this run overrides."""
        return {k: os.environ.get(k) for k in self._URL_ENV_KEYS}

    def _set_environment_vars(self, auth_ctx: Any) -> None:
        """Present ``auth_ctx`` to MLflow for the rest of this call.

        The host and token are scoped to this call through ``single_auth_env``
        (a context-local credential, never written to the process environment,
        so a concurrent evaluation for another identity neither waits for nor
        sees this one's) and the scope is closed by
        :meth:`_restore_environment_vars`. Must be closed on the same thread.
        """
        from contextlib import ExitStack

        from src.services.mlflow.sp_auth import single_auth_env
        from src.utils.databricks_url_utils import DatabricksURLUtils

        window = ExitStack()
        self._auth_window: Optional[ExitStack] = window
        window.enter_context(
            single_auth_env(host=auth_ctx.workspace_url, token=auth_ctx.token)
        )

        api_base = (
            DatabricksURLUtils.construct_llm_base_url(auth_ctx.workspace_url) or ""
        )
        if api_base:
            for key in self._URL_ENV_KEYS:
                os.environ[key] = api_base

    def _restore_environment_vars(
        self, old_env: Dict[str, Optional[str]], auth_ctx: Optional[Any]
    ) -> None:
        """Close the auth window and restore the endpoint URL variables."""
        if not auth_ctx:
            return

        for key, value in old_env.items():
            if value is not None:
                os.environ[key] = value
            elif key in os.environ:
                del os.environ[key]
        window = getattr(self, "_auth_window", None)
        if window is not None:
            self._auth_window = None
            window.close()

    def complete_evaluation(self, run_id: str, auth_ctx: Optional[Any]) -> None:
        """
        Complete MLflow evaluation with GenAI scorers (sync, runs in thread).

        Args:
            run_id: MLflow run ID from create_run()
            auth_ctx: Authentication context for MLflow operations

        This method:
        - Rebuilds evaluation dataset from traces
        - Fetches trace objects for enriched evaluation
        - Configures GenAI scorers based on available data
        - Runs mlflow.genai.evaluate
        - Logs aggregated metrics
        """
        import mlflow
        import pandas as pd

        # Set up environment variables within thread context only
        old_env = self._save_environment_vars()

        try:
            if auth_ctx:
                self._set_environment_vars(auth_ctx)

            # Rebuild dataset similarly to creation step
            mlflow.set_tracking_uri("databricks")

            # Discover traces and build dataset (reuse existing logic)
            related_trace_ids, records = self._discover_traces_and_build_dataset(
                auth_ctx
            )

            # Fallback to single-record dataset if trace-derived dataset is empty
            if not records:
                records = [
                    {
                        "messages": self.inputs_text or "",
                        "predictions": self.prediction_text or "",
                    }
                ]

            eval_df = pd.DataFrame.from_records(records)
            has_ctx_col, has_ref_col = self._detect_extra_columns(eval_df)

            # Build scorers/metrics and run evaluate within the existing run
            try:
                eval_data, has_ctx_col = self._prepare_eval_data(
                    related_trace_ids, eval_df, has_ctx_col, has_ref_col
                )

                # Built-in judges from the shared catalog (the one Optimize
                # uses), called through LLMManager via the judge bridge.
                from src.services.mlflow.evaluation_judges import judge_scorers

                scorers = judge_scorers(
                    self.judge_model,
                    self.judge_route,
                    has_reference=has_ref_col,
                    has_context=has_ctx_col,
                )

                self._attach_to_run(run_id)

                with mlflow.start_run(run_id=run_id):
                    eval_result = self._run_genai_evaluate(eval_data, scorers)
                    self._log_evaluation_results(eval_result, scorers)

            except Exception as e:
                logger.warning(
                    "[MLflowEvaluationRunner] Failed to complete evaluation: %s", e
                )

        finally:
            self._restore_environment_vars(old_env, auth_ctx)

    @staticmethod
    def _column_has_content(eval_df: "pd.DataFrame", column: str) -> bool:
        """Whether any row of ``column`` holds non-blank text."""
        try:
            return bool(eval_df[column].astype(str).str.strip().astype(bool).any())
        except Exception:
            return any(
                isinstance(v, str) and v.strip() for v in eval_df[column].tolist()
            )

    def _detect_extra_columns(self, eval_df: "pd.DataFrame") -> Tuple[bool, bool]:
        """Whether the dataset carries non-blank contexts and references."""
        has_ctx_col = False
        has_ref_col = False
        try:
            if "contexts" in eval_df.columns:
                has_ctx_col = self._column_has_content(eval_df, "contexts")
            if "references" in eval_df.columns:
                has_ref_col = self._column_has_content(eval_df, "references")
        except Exception as exc:
            logger.debug("Could not infer reference column: %s", exc)
        return has_ctx_col, has_ref_col

    def _fallback_record(self) -> Dict[str, Any]:
        """The single record built from the inputs and prediction text."""
        return {
            "inputs": {"query": self.inputs_text or ""},
            "outputs": {"response": self.prediction_text or ""},
        }

    def _prepare_eval_data(
        self,
        related_trace_ids: List[str],
        eval_df: "pd.DataFrame",
        has_ctx_col: bool,
        has_ref_col: bool,
    ) -> Tuple[List[Dict[str, object]], bool]:
        """The scorer's input rows, and whether they carry contexts.

        Prefers the traces' request/response JSON (enriched records), then the
        traces themselves, then the dataframe rows, and finally the single
        inputs/prediction record.
        """
        try:
            trace_objects = self._fetch_traces(related_trace_ids)
            eval_data: List[Dict[str, object]] = self._enriched_records(trace_objects)
            if eval_data:
                has_ctx_col = True
                logger.info(
                    "[MLflowEvaluationRunner] Built %d enriched records from trace JSON",
                    len(eval_data),
                )
            if trace_objects and not eval_data:
                eval_data = self._trace_or_row_records(
                    trace_objects, eval_df, has_ctx_col or has_ref_col
                )
            if not eval_data:
                eval_data = [self._fallback_record()]
        except Exception as e:
            logger.warning(
                "[MLflowEvaluationRunner] Error preparing evaluation data: %s", e
            )
            eval_data = [self._fallback_record()]
        return eval_data, has_ctx_col

    @staticmethod
    def _fetch_traces(trace_ids: List[str]) -> List[object]:
        """The trace objects for ``trace_ids`` that MLflow can return."""
        import mlflow

        trace_objects: List[object] = []
        if trace_ids:
            logger.info(
                "[MLflowEvaluationRunner] Fetching trace objects for evaluation: %s",
                trace_ids,
            )
        for trace_id in trace_ids:
            try:
                trace_obj = mlflow.get_trace(trace_id)
                if trace_obj:
                    trace_objects.append(trace_obj)
                    logger.debug(
                        "[MLflowEvaluationRunner] Successfully fetched trace: %s",
                        trace_id,
                    )
            except Exception as e:
                logger.warning(
                    "[MLflowEvaluationRunner] Failed to fetch trace %s: %s", trace_id, e
                )
        return trace_objects

    @staticmethod
    def _enriched_records(trace_objects: Sequence[object]) -> List[Dict[str, object]]:
        """Records read from the traces' request/response JSON. Empty when any
        trace's JSON is not an object: the enrichment is dropped as a whole."""
        records: List[Dict[str, object]] = []
        try:
            for t in trace_objects:
                rec = enriched_record(t)
                if rec is not None:
                    records.append(rec)
        except AttributeError as exc:
            logger.debug("Could not enrich trace JSON: %s", exc)
            return []
        return records

    @staticmethod
    def _valid_request_traces(trace_objects: Sequence[object]) -> List[object]:
        """The traces that carry request JSON (the others cannot be scored)."""
        valid_traces: List[object] = []
        try:
            for t in trace_objects:
                if has_request_json(t):
                    valid_traces.append(t)
                else:
                    logger.debug(
                        "[MLflowEvaluationRunner] Skipping trace without request JSON"
                    )
        except Exception as exc:
            logger.debug("Could not validate trace: %s", exc)
        return valid_traces

    def _trace_or_row_records(
        self,
        trace_objects: Sequence[object],
        eval_df: "pd.DataFrame",
        prefer_records: bool,
    ) -> List[Dict[str, object]]:
        """Trace-based rows, unless record-based evaluation is preferred (the
        dataset carries contexts or references) or no trace is scorable."""
        valid_traces = self._valid_request_traces(trace_objects)
        if valid_traces and not prefer_records:
            logger.info(
                "[MLflowEvaluationRunner] Using trace-based evaluation with %d traces",
                len(valid_traces),
            )
            return [{"trace": t} for t in valid_traces]
        logger.info("[MLflowEvaluationRunner] Using inputs/outputs/expectations format")
        return records_from_frame(eval_df)

    def _run_genai_evaluate(
        self, eval_data: Sequence[Dict[str, object]], scorers: list
    ) -> object:
        """Run ``mlflow.genai.evaluate`` on the rows with the judge route in force."""
        from src.services.mlflow.evaluation_judges import judging

        try:
            import mlflow.genai

            logger.info(
                "[MLflowEvaluationRunner] Running mlflow.genai.evaluate for job_id=%s",
                self.job_id,
            )

            from_types = (
                "trace" if (eval_data and "trace" in eval_data[0]) else "records"
            )
            logger.info(
                "[MLflowEvaluationRunner] Eval mode=%s, rows=%d",
                from_types,
                len(eval_data),
            )

            with judging(self.judge_route):
                eval_result = mlflow.genai.evaluate(
                    data=eval_data, scorers=scorers if scorers else []
                )
            logger.info(
                "[MLflowEvaluationRunner] mlflow.genai.evaluate completed successfully"
            )

        except Exception as e:
            logger.error("[MLflowEvaluationRunner] mlflow.genai.evaluate failed: %s", e)
            raise
        return eval_result

    @staticmethod
    def _attach_to_run(run_id: str) -> None:
        """Make ``run_id`` the active run, in its own experiment."""
        import mlflow

        # Ensure we attach to the same run/environment safely
        try:
            from mlflow.tracking import MlflowClient

            client = MlflowClient()
            _run = client.get_run(run_id)
            _exp = client.get_experiment(_run.info.experiment_id)
            if _exp and getattr(_exp, "name", None):
                try:
                    mlflow.set_experiment(_exp.name)
                except Exception as exc:
                    logger.debug("Could not set MLflow experiment: %s", exc)
        except Exception as exc:
            logger.debug("Could not look up source run experiment: %s", exc)

        try:
            ar = mlflow.active_run()
            if ar and cast(Any, getattr(ar, "info", object())).run_id != run_id:
                mlflow.end_run()
        except Exception as exc:
            logger.debug("Could not end stale active run: %s", exc)

        with contextlib.suppress(Exception):
            os.environ["MLFLOW_RUN_ID"] = run_id

    def _log_evaluation_results(self, eval_result: object, scorers: list) -> None:
        """Log the scorer parameters, the result table and the judge means."""
        try:
            self._log_judge_params(scorers)
            if eval_result is not None:
                tbl = None
                if hasattr(eval_result, "tables"):
                    tbl = eval_result.tables.get("eval_results_table")
                if tbl is not None:
                    self._log_results_table(tbl)
        except Exception as exc:
            logger.debug("Could not finish metric aggregation: %s", exc)

    def _log_judge_params(self, scorers: list) -> None:
        """Log which scorers ran and the judge model they called."""
        import mlflow

        try:
            mlflow.log_params(
                {
                    "genai_scorers": ",".join(
                        [type(s).__name__ for s in (scorers or [])]
                    )
                    or "",
                    "genai_judge_model": str(self.judge_model or ""),
                }
            )
        except Exception as exc:
            logger.debug("Could not log eval run params: %s", exc)

    def _log_results_table(self, tbl: "pd.DataFrame") -> None:
        """Log the per-row results as a CSV artifact, then the judge means."""
        import io

        import mlflow

        csv_buf = io.StringIO()
        tbl.to_csv(csv_buf, index=False)
        mlflow.log_text(csv_buf.getvalue(), artifact_file="eval_results.csv")
        self._log_judge_means(tbl)

    def _log_judge_means(self, tbl: "pd.DataFrame") -> None:
        """Log the mean of every numeric judge column."""
        import mlflow
        import pandas as _pd

        try:
            df = tbl if isinstance(tbl, _pd.DataFrame) else _pd.DataFrame(tbl)
            numeric_cols = [
                c for c in df.columns if _pd.api.types.is_numeric_dtype(df[c])
            ]
            agg_logged: Dict[str, float] = {}
            for col in numeric_cols:
                try:
                    mean_val = float(df[col].mean())
                    metric_name = _metric_name(col)
                    mlflow.log_metric(f"{metric_name}_mean", mean_val)
                    agg_logged[f"{metric_name}_mean"] = mean_val
                except Exception as exc:
                    logger.debug("Skip metric %s: %s", col, exc)
                    continue
            if agg_logged:
                logger.info(
                    "[MLflowEvaluationRunner] Judge metrics (means): %s", agg_logged
                )
        except Exception as _agg_e:
            logger.warning(
                "[MLflowEvaluationRunner] Failed to aggregate metrics: %s", _agg_e
            )
