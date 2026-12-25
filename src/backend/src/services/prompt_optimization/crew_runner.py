"""The CREW optimization worker — runs inside a thread, no event loop.

Mixed into ``PromptOptimizationService`` rather than composed, so this is pure
movement: every method still reads ``self`` exactly as it did in the single
3,031-line file, and the public surface is unchanged.

``_execute_crew_optimization_sync`` is the outline of one run; the steps it
takes live beside it: the run's inputs (``CrewOptimizationJob``), the human
review signal, the candidate executor GEPA calls as ``predict_fn``, and the
judge behind the ``output_correct`` scorer. The prompts they send are in
``gepa/crew_prompts.py``.
"""

import asyncio
import copy
import hashlib
import logging
import os
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Unpack,
)

from src.services.prompt_optimization.gepa import (
    candidate_run,
    crew_prompts,
    reflection,
)
from src.services.prompt_optimization.gepa.crew_doc import (
    _parse_crew_doc,
    _parse_requirement_lines,
)
from src.services.prompt_optimization.gepa.crew_job import (
    CrewOptimizationArgs,
    CrewOptimizationJob,
)
from src.services.prompt_optimization.gepa.grading import (
    _grade_judge_verdict,
    _median_sample,
    _to_float,
)
from src.services.prompt_optimization.gepa.judge_memory import (
    JudgeMemory,
    majority_embedder,
)
from src.services.prompt_optimization.gepa.reflection import (
    _GEPA_REFLECTION_STATE,
    _install_gepa_reflection_bridge,
    _judge_sample_count,
    _make_reflection_fn,
    _preflight_reflection,
)
from src.services.prompt_optimization.gepa.registered_judges import (
    grade_registered_judges,
)
from src.services.prompt_optimization.labels.review import trace_tags
from src.services.prompt_optimization.run_state import _RUNS
from src.utils.databricks_app import fallback_trace_experiment

if TYPE_CHECKING:
    from mlflow import MlflowClient

    from src.services.prompt_optimization.builtin_judges.runner import (
        BuiltinJudgeRunner,
        BuiltinVerdict,
    )
    from src.services.prompt_optimization.judge_registry import JudgeSpec

logger = logging.getLogger(__name__)

#: The crew-doc fields a candidate document may rewrite on each agent/task.
_CREW_DOC_FIELDS = ("role", "goal", "backstory", "description", "expected_output")


@dataclass
class _TrainingSignal:
    """What human review contributes to a run: the training row and requirements."""

    objective_for_training: str
    train_expectations: Dict[str, object]
    human_requirements: List[str]


class CrewRunnerMixin:
    @staticmethod
    def _execute_crew_optimization_sync(
        loop: asyncio.AbstractEventLoop, **options: Unpack[CrewOptimizationArgs]
    ) -> Dict[str, Any]:
        """Blocking crew-optimization body (worker thread). Mirrors the
        template body's MLflow span setup; predict = execute the crew.

        ``options`` are the fields of ``CrewOptimizationJob``."""
        job = CrewOptimizationJob(loop=loop, **options)
        os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
        import mlflow
        from mlflow.entities import Feedback
        from mlflow.genai import optimize_prompts
        from mlflow.genai.optimize import GepaPromptOptimizer
        from mlflow.genai.scorers import scorer
        from mlflow.models.evaluation.utils.trace import FLAVOR_TO_MODULE_NAME
        from mlflow.utils.autologging_utils import AUTOLOGGING_INTEGRATIONS

        os.environ["MLFLOW_REGISTRY_URI"] = job.registry_uri
        mlflow.set_registry_uri(job.registry_uri)
        client = mlflow.MlflowClient(registry_uri=job.registry_uri)

        local_mode = not job.registry_uri.startswith("databricks")
        prev_tracking = mlflow.get_tracking_uri()
        if local_mode:
            mlflow.set_tracking_uri(job.registry_uri)
        saved_exp_env = {
            k: os.environ.pop(k, None)
            for k in ("MLFLOW_EXPERIMENT_NAME", "MLFLOW_EXPERIMENT_ID")
        }
        saved_autolog_flags = _disable_autologging(
            FLAVOR_TO_MODULE_NAME, AUTOLOGGING_INTEGRATIONS
        )

        try:
            prompt_uri = _start_run(job)
            signal = _training_signal(job)
            judge = _CrewJudge(job, signal, _load_registered_judges(job))
            executor = _CandidateExecutor(job, client, prompt_uri)

            def predict_fn(**inputs: object) -> str:
                return executor.predict(inputs)

            @scorer
            def output_format(outputs: object) -> float:
                text = str(outputs or "").strip()
                return 1.0 if len(text) > 50 else 0.0

            @scorer
            def output_correct(inputs: Dict[str, object], outputs: object) -> Feedback:
                grade_value, rationale = judge.grade(inputs, outputs)
                return Feedback(
                    name="output_correct", value=grade_value, rationale=rationale
                )

            _install_reflection(job)
            from src.services.mlflow.sp_auth import pat_auth_env

            with pat_auth_env(), _suppressed_trace_reads():
                result = optimize_prompts(
                    predict_fn=predict_fn,
                    train_data=[
                        {
                            "inputs": {"request": signal.objective_for_training},
                            "expectations": signal.train_expectations,
                        }
                    ],
                    prompt_uris=[prompt_uri],
                    optimizer=GepaPromptOptimizer(
                        # Inert placeholder — the bridge swaps in the LLMManager
                        # -backed callable; this string is parsed, never called.
                        reflection_model="openai:/kasal-llm-manager",
                        # METRIC calls are decoupled from crew EXECUTIONS: with
                        # the caches (ours + gepa's) most metric calls are free
                        # re-scores, so the user's number stays a hard cap on real
                        # executions while GEPA gets iteration headroom. Observed
                        # live without this: a 10-execution budget stopped after 4
                        # executions because cached re-evaluations had consumed
                        # the metric budget.
                        max_metric_calls=job.max_metric_calls * 2 + 3,
                        gepa_kwargs=crew_prompts.crew_gepa_kwargs(),
                    ),
                    scorers=[output_format, output_correct],
                    aggregation=_aggregation,
                    enable_tracking=local_mode,
                )
        finally:
            _GEPA_REFLECTION_STATE.reflection_fn = None
            if local_mode:
                mlflow.set_tracking_uri(prev_tracking)
            for k, old in saved_exp_env.items():
                if old is not None:
                    os.environ[k] = old
            _restore_autologging(AUTOLOGGING_INTEGRATIONS, saved_autolog_flags)

        optimized = result.optimized_prompts[0]
        optimized_fields = _parse_crew_doc(str(optimized.template)) or {}
        return {
            "optimized_template": optimized.template,
            "optimized_fields": optimized_fields,
            "initial_score": _to_float(getattr(result, "initial_eval_score", None)),
            "final_score": _to_float(getattr(result, "final_eval_score", None)),
            "prompt_uri": getattr(optimized, "uri", None),
        }


# ---------------------------------------------------------------------------
# Process state a run changes and puts back
# ---------------------------------------------------------------------------


def _disable_autologging(
    flavors: Iterable[str], integrations: Dict[str, Dict[str, object]]
) -> Dict[str, object]:
    """Turn every autolog flavor off; return each one's previous ``disable`` flag."""
    saved_autolog_flags: Dict[str, object] = {}
    for _flavor in flavors:
        cfg = integrations.setdefault(_flavor, {})
        saved_autolog_flags[_flavor] = cfg.get("disable")
        cfg["disable"] = True
    return saved_autolog_flags


def _restore_autologging(
    integrations: Dict[str, Dict[str, object]], saved_autolog_flags: Dict[str, object]
) -> None:
    """Put back the ``disable`` flags ``_disable_autologging`` saved."""
    for _flavor, old_flag in saved_autolog_flags.items():
        if old_flag is None:
            integrations.get(_flavor, {}).pop("disable", None)
        else:
            integrations[_flavor]["disable"] = old_flag


@contextmanager
def _suppressed_trace_reads() -> Iterator[None]:
    """Make ``mlflow.get_trace`` return None for the duration.

    optimize_prompts re-enables tracing per eval and calls
    mlflow.get_trace(request_id, silent=True) to read each trace back.
    On a Databricks App that read blocks/retries against trace storage
    the app often can't reach, and MLflow runs the evals in its OWN
    ThreadPoolExecutor with future.result() and NO timeout — so a single
    blocked get_trace hangs the whole optimize call and the run sits at
    'running' forever (observed: 1/N executions, then stuck). OUR scorers
    (output_format/output_correct) take only inputs/outputs, never the
    trace, so short-circuit get_trace to return None immediately for the
    duration. Restored after. silent=True already means callers tolerate
    a missing trace, so this only removes a blocking round trip.

    The caller also scopes the SP bearer to the whole call (``pat_auth_env``):
    MLflow fires get_trace() per eval INSIDE optimize_prompts, which resolves a
    SQL warehouse via a bare WorkspaceClient(). On Databricks Apps the injected
    DATABRICKS_AUTH_TYPE=oauth-m2m makes that client fail ("cannot configure
    default credentials ... auth_type=oauth-m2m") and stops the run
    mid-optimization. The scope is context-local, reaches MLflow's worker
    pools, is never written to os.environ, and is a no-op without SP creds.
    """
    import mlflow

    original = getattr(mlflow, "get_trace", None)
    if original is None:
        yield
        return

    def _noop_get_trace(*_a: object, **_k: object) -> None:
        return None

    mlflow.get_trace = _noop_get_trace
    try:
        yield
    finally:
        mlflow.get_trace = original


# ---------------------------------------------------------------------------
# Run setup: reflection, the baseline prompt, the experiment
# ---------------------------------------------------------------------------


def _start_run(job: CrewOptimizationJob) -> str:
    """Preflight the reflection model, register the baseline, pin the experiment.

    Returns the registered baseline prompt's URI.
    """
    import mlflow

    # Fail fast on a dead reflection model — before ANY crew execution.
    _preflight_reflection(
        job.loop, job.reflection_model, job.group_context, job.user_token
    )
    prompt_uri = _register_baseline_prompt(job)
    logger.info(f"Crew optimization stage=optimize prompt_uri={prompt_uri}")

    # Pin the experiment AFTER register_prompt (the experiment lookup
    # before registration is what spawned the deadlocking link thread).
    # Traces, registered judges, and assessments are all per-experiment,
    # and the request-context endpoints resolve MLFLOW_EXPERIMENT_NAME —
    # the run must land on the SAME experiment or judges/evals become
    # invisible to each other (observed: scorers registered on 'kasal',
    # run searching the default experiment).
    # Pin on BOTH backends — scorers/judges are per-experiment, so the
    # scorer lookup below must run against the same experiment they were
    # registered on: the one Configuration → MLflow resolves to
    # (``crew_traces_experiment``, where judges are registered by
    # JudgeOperationsMixin and this run's traces land), on either backend.
    exp_name = job.crew_traces_experiment or fallback_trace_experiment(
        getattr(job.group_context, "primary_group_id", None)
    )
    try:  # None (nothing configured) raises and is logged, never invented
        mlflow.set_experiment(exp_name)
    except Exception as exp_err:
        logger.warning(f"Could not pin experiment '{exp_name}': {exp_err}")
    return prompt_uri


def _register_baseline_prompt(job: CrewOptimizationJob) -> str:
    """Register the baseline crew document; the URI GEPA optimizes."""
    import mlflow

    try:
        # On Databricks Apps the env carries BOTH the app SP's OAuth
        # creds and a PAT (DATABRICKS_TOKEN, exported by the LLM auth
        # path). The Databricks SDK refuses "oauth and pat" and MLflow
        # falls back to legacy auth, so the registry call is not made as
        # the granted SP → a misleading PERMISSION_DENIED. Scope the SP
        # bearer to this call (sp_auth; no env writes) and build the
        # client INSIDE the scope so it resolves that credential.
        from src.services.mlflow.sp_auth import sp_single_auth

        with sp_single_auth():
            reg_client = mlflow.MlflowClient(registry_uri=job.registry_uri)
            prompt_version = reg_client.register_prompt(
                name=job.prompt_name,
                template=job.baseline_doc,
                commit_message=(
                    "crew baseline registered by Kasal prompt optimization"
                ),
            )
    except Exception as reg_err:
        # A UC permission denial here is almost always the app SP missing
        # MANAGE on the schema (ALL PRIVILEGES excludes it). Re-raise with
        # the exact GRANT so the run's error tells the user how to fix it.
        from src.services.prompt_optimization.gepa.registry_errors import (
            is_permission_denied,
            prompt_registry_grant_hint,
        )

        if is_permission_denied(reg_err):
            raise ValueError(prompt_registry_grant_hint(job.prompt_name)) from reg_err
        raise
    prompt_uri: str = prompt_version.uri
    return prompt_uri


def _install_reflection(job: CrewOptimizationJob) -> None:
    """Route GEPA's reflection calls through LLMManager for this run."""
    reflection_fn = _make_reflection_fn(
        job.loop, job.reflection_model, job.group_context, job.user_token
    )
    _install_gepa_reflection_bridge()
    _GEPA_REFLECTION_STATE.reflection_fn = reflection_fn


# ---------------------------------------------------------------------------
# Human review: requirements and the training row
# ---------------------------------------------------------------------------


def _training_signal(job: CrewOptimizationJob) -> _TrainingSignal:
    """The training row and requirements human review contributes to this run.

    HUMAN JUDGMENT via MLflow Assessments: every evaluation logs its
    deliverable as a trace (tagged with the crew and workspace);
    Feedback and Expectations the user adds on those traces were
    harvested at run start and steer the judge on this run.
    """
    train_expectations: Dict[str, object] = dict(job.label_expectations or {})
    human_requirements = list(job.human_requirements)
    if not human_requirements:
        return _TrainingSignal(job.objective, train_expectations, human_requirements)

    human_requirements = _distill_requirements(job, human_requirements)
    req_block = "\n".join(f"- {r}" for r in human_requirements)
    # Ground truth rides GEPA's expectations channel too — the
    # reflective dataset surfaces it to the mutator as explicit
    # targets, not just prose inside the request.
    train_expectations["human_requirements"] = req_block[:2000]
    # The requirements must ALSO reach GEPA's reflection model,
    # which only sees training inputs and scorer feedback — a
    # judge that grades 0 "because wrong region" is useless to a
    # mutator that never learns the region requirement (observed
    # live: flat 0-scores with mutations blind to the human's why).
    objective_for_training = (
        job.objective
        + "\nHard requirements from human review of past answers:\n"
        + req_block
    )
    logger.info(
        "Crew optimization: using "
        f"{len(human_requirements)} distilled human requirements"
    )
    return _TrainingSignal(
        objective_for_training, train_expectations, human_requirements
    )


def _distill_requirements(job: CrewOptimizationJob, notes: List[str]) -> List[str]:
    """LLM-refine the raw complaints into at most 5 testable imperatives.

    The raw notes are kept when the refinement fails or yields nothing (see
    ``crew_prompts.requirement_distillation_messages`` for why it runs).
    """
    try:
        refined_text = reflection._sync_llm_completion(
            job.loop,
            messages=crew_prompts.requirement_distillation_messages(notes),
            model=job.judge_model,
            max_tokens=800,
            group_context=job.group_context,
            user_token=job.user_token,
        )
        refined = _parse_requirement_lines(refined_text)
        if refined:
            return refined[:5]
    except Exception as distill_err:
        logger.warning(
            f"Requirement distillation failed; using raw notes: {distill_err}"
        )
    return notes


# ---------------------------------------------------------------------------
# Candidate execution — GEPA's predict function
# ---------------------------------------------------------------------------


def _apply_fields(
    agents_yaml: Dict[str, Dict[str, object]],
    tasks_yaml: Dict[str, Dict[str, object]],
    fields: Dict[str, str],
) -> Tuple[Dict[str, Dict[str, object]], Dict[str, Dict[str, object]]]:
    """Copies of the crew's agents and tasks with a candidate's fields applied."""
    agents_over = copy.deepcopy(agents_yaml)
    tasks_over = copy.deepcopy(tasks_yaml)
    for cfg_map in (agents_over, tasks_over):
        for entity in cfg_map.values():
            prefix = entity.pop("_field_prefix", None)
            if not prefix:
                continue
            for field_name in _CREW_DOC_FIELDS:
                key = f"{prefix}.{field_name}"
                if key in fields and fields[key].strip():
                    entity[field_name] = fields[key].strip()
    return agents_over, tasks_over


class _CandidateExecutor:
    """Run the crew for a candidate document, once per DISTINCT document.

    Result caches, keyed by content. GEPA re-evaluates the SAME candidate doc
    many times (upfront smoke test, baseline valset pass, and a fresh
    reflective-minibatch pass EVERY iteration). Uncached, those re-runs burned
    most of a small execution budget re-measuring the baseline — a 4-execution
    run bought exactly ONE distinct candidate (observed live:
    total_metric_calls=7, candidates=1). Worse, the stochastic judge
    re-grading identical prompts drew 0.0 and then 4/10 two minutes apart, so
    accept/reject was a coin flip. With caching, each DISTINCT candidate
    costs exactly one execution and one judgment, and comparisons against the
    baseline are stable within the run.
    """

    def __init__(
        self, job: CrewOptimizationJob, client: "MlflowClient", prompt_uri: str
    ) -> None:
        self._job = job
        self._client = client
        self._prompt_uri = prompt_uri
        self._expected_keys = set(job.field_keys)
        self._deliverable_cache: Dict[str, str] = {}
        # Serializes check-then-execute: mlflow's eval harness runs batch records
        # through a thread pool, and concurrent calls for the SAME candidate all
        # missed the cache and each ran the crew (observed live: two executions of
        # one candidate finishing in the same second). GEPA itself steps
        # sequentially, so the lock costs nothing in wall-clock.
        self._execute_lock = threading.Lock()

    def predict(self, inputs: Dict[str, object]) -> str:
        """The deliverable for the prompt version GEPA has loaded as current."""
        job = self._job
        run_entry = _RUNS.get(job.cancel_run_id, {}) if job.cancel_run_id else {}
        # User-requested stop: abort BEFORE spending a crew execution.
        if run_entry.get("cancel_requested"):
            raise RuntimeError("Cancelled by user")
        candidate = self._client.load_prompt(self._prompt_uri)
        doc_key = hashlib.sha256(candidate.template.encode("utf-8")).hexdigest()
        with self._execute_lock:
            return self._predict_locked(doc_key, candidate, run_entry, inputs)

    def _predict_locked(
        self,
        doc_key: str,
        candidate: Any,
        run_entry: Dict[str, Any],
        inputs: Dict[str, object],
    ) -> str:
        job = self._job
        # Cache lookup BEFORE the cap check: re-evaluations of an
        # already-executed candidate (usually the baseline) stay
        # truthful even after the budget is spent.
        if doc_key in self._deliverable_cache:
            return self._deliverable_cache[doc_key]
        # HARD execution cap: the user's budget is a promise about crew
        # executions, but GEPA overshoots (parallel batches are only
        # budget-checked between iterations, plus the upfront smoke test). Once
        # the cap is spent, further NEW candidates get a free empty result —
        # they score 0, never win, and GEPA wraps up returning the best
        # already-evaluated candidate.
        if run_entry.get("executions_used", 0) >= job.max_metric_calls:
            logger.info(
                "Crew optimization execution cap reached "
                f"({job.max_metric_calls}); skipping further executions"
            )
            return ""
        fields = _parse_crew_doc(candidate.template)
        # Malformed candidates never execute — free rejection.
        if fields is None or set(fields) != self._expected_keys:
            return ""
        if run_entry:
            run_entry["executions_used"] = run_entry.get("executions_used", 0) + 1
        agents_over, tasks_over = _apply_fields(job.agents_yaml, job.tasks_yaml, fields)
        deliverable = candidate_run._sync_run_crew(
            job.loop,
            agents_yaml=agents_over,
            tasks_yaml=tasks_over,
            model=job.target_model,
            timeout=job.execution_timeout,
            group_context=job.group_context,
            user_token=job.user_token,
        )
        self._deliverable_cache[doc_key] = deliverable
        if run_entry:
            run_entry["candidates_tried"] = len(self._deliverable_cache)
        if job.crew_id:
            _log_eval_trace(job, candidate.template, inputs, deliverable)
        return deliverable


def _log_eval_trace(
    job: CrewOptimizationJob,
    template: str,
    inputs: Dict[str, object],
    deliverable: str,
) -> None:
    """Log one evaluation as an MLflow trace the user can review.

    The user attaches Feedback/Expectations (Assessments panel) that steer the
    judge on the next run. Advisory only — never fail the eval over it. Both
    backends: the review is how labels are suggested.
    """
    import mlflow

    try:
        with mlflow.start_span(name="crew_optimization_eval") as span:
            span.set_inputs(
                {
                    "objective": inputs.get("request", job.objective),
                    "candidate_prompts": template[:4000],
                }
            )
            span.set_outputs({"deliverable": deliverable[:8000]})
            mlflow.update_current_trace(tags=trace_tags(job.crew_id, job.group_id))
    except Exception as trace_err:
        # Warning, not debug: a lost trace means the user
        # cannot grade that answer (a baseline eval vanished
        # silently this way, observed live).
        logger.warning(f"Eval trace logging failed: {trace_err}")


# ---------------------------------------------------------------------------
# Judging — the output_correct scorer and the aggregate
# ---------------------------------------------------------------------------


def _load_registered_judges(job: CrewOptimizationJob) -> List["JudgeSpec"]:
    """The crew's judges from the MLflow prompt registry.

    CUSTOM JUDGES: the crew's judges from the MLflow prompt registry
    (created in Kasal's Optimize dialog) participate in
    scoring alongside the built-in judge — users author evaluation
    criteria there and optimization honors them automatically. Works
    on both backends: local server (dev) and Databricks managed MLflow,
    where the run has already authenticated + pinned the experiment.
    """
    if not job.crew_id:
        return []
    try:
        # Only judges ASSIGNED to this crew (scoped by name prefix)
        # participate — the shared library is inert until assigned.
        # Read from the prompt registry the run already resolved
        # (registry_uri + the crew prompt's UC prefix); never from the
        # scorer registry, which on Databricks is the monitoring job.
        from src.services.prompt_optimization.judge_registry import (
            JudgeRegistry,
            uc_schema_of,
        )
        from src.services.prompt_optimization.judges import JudgeOperationsMixin

        registered_scorers = JudgeRegistry(
            job.registry_uri, uc_schema_of(job.registry_uri, job.prompt_name)
        ).list(JudgeOperationsMixin._crew_judge_prefix(job.crew_id))
        if registered_scorers:
            logger.info(
                "Crew optimization: using the crew's judges: "
                + ", ".join(s.name for s in registered_scorers)
            )
        return registered_scorers
    except Exception as scorer_err:
        logger.warning(f"Could not load registered MLflow judges: {scorer_err}")
        return []


def _builtin_judge_runner(
    job: CrewOptimizationJob, human_requirements: List[str]
) -> Optional["BuiltinJudgeRunner"]:
    """The MLflow built-in judges the user picked for this run, if any.

    mlflow is imported by now, so the lazy import below is safe.
    """
    from src.services.prompt_optimization.builtin_judges import bridge
    from src.services.prompt_optimization.builtin_judges.runner import (
        BuiltinJudgeRunner,
    )

    return BuiltinJudgeRunner.for_run(
        job.builtin_judges,
        job.judge_model,
        bridge.JudgeRoute(job.loop, job.group_context, job.user_token),
        rubric=job.rubric,
        # The label judges' row: the user's labels, and the refined
        # review requirements as ExpectationsGuidelines' guidelines.
        expectations={
            **(job.label_expectations or {}),
            **({"guidelines": human_requirements} if human_requirements else {}),
        },
    )


def _combine_verdicts(
    grades: List[float], verdicts: Sequence["BuiltinVerdict"]
) -> Tuple[float, List[str]]:
    """Fold Kasal's judge grades and the built-in verdicts into one grade."""
    from src.services.prompt_optimization.builtin_judges.runner import (
        combine as combine_builtin_verdicts,
    )

    return combine_builtin_verdicts(grades, verdicts)


class _CrewJudge:
    """The grader behind the ``output_correct`` scorer.

    GRADED, not binary: a pass/fail judge saturates at 1.0 for any
    acceptable baseline, leaving GEPA no gradient to climb (observed
    live: 1.00 -> 1.00 with zero exploration payoff). A harsh 0-10
    rubric keeps ordinary output around 6-7 so better prompts can
    actually outscore the baseline.

    The scorer returns an mlflow Feedback (value + rationale), NOT a bare
    float: rationales are the ONLY textual signal the GEPA
    reflection model receives about WHY a candidate scored low
    (mlflow folds Feedback.rationale into the reflective
    dataset). With floats, mutations were blind guesses — the
    judge knew "wrong region, rentals not sales" but the mutator
    never heard it (observed live: 1 requirement-aware candidate
    in ~10 runs).
    """

    def __init__(
        self,
        job: CrewOptimizationJob,
        signal: _TrainingSignal,
        registered_scorers: List["JudgeSpec"],
    ) -> None:
        self._job = job
        self._requirements = signal.human_requirements
        self._registered_scorers = registered_scorers
        embedder_config = majority_embedder(
            [a.get("embedder_config") for a in job.agents_yaml.values()]
        )
        self._judge_memories = {
            judge.name: JudgeMemory(
                judge, job.loop, embedder_config, job.group_context, job.user_token
            )
            for judge in registered_scorers
        }
        self._builtin_runner = _builtin_judge_runner(job, self._requirements)
        self._judge_cache: Dict[str, Tuple[float, str]] = {}
        # Cached by (objective, rubric): one extra judge call per RUN, not
        # per candidate. Computed lazily so a run that never reaches
        # grading pays nothing.
        self._reference_cache: Dict[str, str] = {}

    def grade(self, inputs: Dict[str, object], outputs: object) -> Tuple[float, str]:
        """``(grade, rationale)`` for one deliverable; cached per distinct text."""
        text = str(outputs or "").strip()
        if not text:
            return 0.0, "Empty deliverable — the crew produced no output."
        text_key = hashlib.sha256(text.encode("utf-8")).hexdigest()
        cached = self._judge_cache.get(text_key)
        if cached is not None:
            return cached

        grades: List[float] = []
        rationale_parts: List[str] = []
        median = self._median_judge_sample(self._judge_messages(inputs, text))
        if median is not None:
            median_grade, median_rationale = median
            grades.append(median_grade)
            if median_rationale:
                rationale_parts.append(median_rationale)
        # Custom judges (gepa/registered_judges.py), then the selected
        # MLflow built-ins (builtin_judges/runner.py), fold into one grade.
        request_text = str(inputs.get("request", self._job.objective))
        custom_grades, custom_lines = grade_registered_judges(
            self._job.loop,
            self._registered_scorers,
            self._judge_memories,
            request_text,
            text,
            self._job.judge_model,
            self._job.group_context,
            self._job.user_token,
        )
        grades += custom_grades
        rationale_parts += custom_lines
        verdicts = (
            self._builtin_runner.score(request_text, text)
            if self._builtin_runner
            else []
        )
        grade_value, builtin_lines = _combine_verdicts(grades, verdicts)
        rationale = "\n".join(rationale_parts + builtin_lines)[:4000]
        self._judge_cache[text_key] = (grade_value, rationale)
        return grade_value, rationale

    def _judge_messages(
        self, inputs: Dict[str, object], text: str
    ) -> crew_prompts.Messages:
        """CHECKLIST grading with human requirements, else ANSWER-FIRST grading."""
        if self._requirements:
            return crew_prompts.checklist_judge_messages(
                self._job.rubric, self._requirements, text
            )
        return crew_prompts.answer_first_judge_messages(
            inputs.get("request", self._job.objective),
            self._job.rubric,
            self._judge_reference(),
            text,
        )

    def _median_judge_sample(
        self, judge_messages: crew_prompts.Messages
    ) -> Optional[Tuple[float, str]]:
        """The median of N judge samples, or None when none could be graded.

        MULTI-SAMPLE + MEDIAN. One draw made accept/reject a coin
        flip: the same prompt has been graded 0.0 and then 4/10 two
        minutes apart. N samples reduced by median absorb that. The
        per-candidate cost is bounded because the judge cache means a
        DISTINCT deliverable is only ever sampled once per run.
        """
        sample_count = _judge_sample_count(self._job.judge_samples)
        samples: List[tuple] = []
        judge_error: Optional[Exception] = None
        for index in range(sample_count):
            messages = crew_prompts.sample_messages(judge_messages, sample_count)
            try:
                verdict = reflection._sync_llm_completion(
                    self._job.loop,
                    messages=messages,
                    model=self._job.judge_model,
                    # Room for forced-thinking models (Kimi K2.x): even
                    # 300 tokens were consumed entirely by reasoning,
                    # leaving empty visible content (observed live).
                    max_tokens=1500,
                    group_context=self._job.group_context,
                    user_token=self._job.user_token,
                )
            except Exception as judge_err:
                logger.error(
                    f"Crew optimization judge call failed "
                    f"(sample {index + 1}/{sample_count}): {judge_err}"
                )
                judge_error = judge_err
                continue
            sample = _grade_judge_verdict(verdict, len(self._requirements))
            if sample is not None:
                samples.append(sample)
        if not samples and judge_error is not None:
            # A broken judge must be LOUD: silent zeros flatten the
            # whole score landscape and make runs look like "no
            # improvement possible" (observed live with an unsupported
            # judge provider — every grade was an exception). Only
            # raised when NO sample survived; a partial outage still
            # yields a usable median.
            raise judge_error
        if not samples:
            return None
        median_grade, median_rationale = _median_sample(samples)
        return median_grade, median_rationale

    def _judge_reference(self) -> str:
        """The judge's own reference answer for this objective + rubric.

        Before grading anything, the judge writes the answer IT would give
        (see ``crew_prompts.reference_answer_messages``), and every candidate
        is then graded against that fixed reference.
        """
        job = self._job
        key = hashlib.sha256(
            f"{job.objective}\x00{job.rubric}".encode("utf-8")
        ).hexdigest()
        if key in self._reference_cache:
            return self._reference_cache[key]
        reference = ""
        try:
            reference = (
                reflection._sync_llm_completion(
                    job.loop,
                    messages=crew_prompts.reference_answer_messages(
                        job.objective, job.rubric
                    ),
                    model=job.judge_model,
                    max_tokens=1500,
                    group_context=job.group_context,
                    user_token=job.user_token,
                )
                or ""
            ).strip()
        except Exception as ref_err:
            # Degrade to reference-free grading rather than failing the
            # run — but say so loudly, because that is the exploitable
            # mode this whole step exists to remove.
            logger.warning(
                "Could not establish the judge's reference answer "
                f"({ref_err}); grading falls back to REFERENCE-FREE, "
                "which is exploitable by the optimizer."
            )
        self._reference_cache[key] = reference
        if reference:
            logger.info(
                "Crew optimization: judge committed a reference answer "
                f"({len(reference)} chars) before seeing any candidate"
            )
        return reference


def _aggregation(scores: Mapping[str, object]) -> float:
    """The run's objective: 0.3 x format + 0.7 x correctness.

    Registered judges are already averaged INSIDE output_correct.
    Scores arrive RAW: a scorer that returned a Feedback shows up
    here as the Feedback object, not its numeric value.
    """
    fmt = _num(scores.get("output_format"))
    correct = _num(scores.get("output_correct"))
    return 0.3 * fmt + 0.7 * correct


def _num(value: Any) -> float:
    """A score as a float: a Feedback's value, or the raw value; 0.0 if unusable."""
    value = getattr(value, "value", value)
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0
