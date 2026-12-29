"""Candidate execution — the ``predict_fn`` GEPA calls for each candidate.

A candidate is a rewritten crew document. ``_CandidateExecutor`` runs the crew
with that document's fields applied, at most once per distinct document and
within the user's execution budget. Split out of ``crew_runner``, which builds
one per run and hands it the hook that logs each fresh deliverable as a
reviewable trace.
"""

import copy
import hashlib
import logging
import threading
from typing import TYPE_CHECKING, Callable, Dict, MutableMapping, Protocol, Tuple

from src.services.prompt_optimization.gepa import candidate_run
from src.services.prompt_optimization.gepa.crew_doc import _parse_crew_doc
from src.services.prompt_optimization.gepa.crew_job import CrewOptimizationJob
from src.services.prompt_optimization.run_state import _RUNS

if TYPE_CHECKING:
    from mlflow import MlflowClient

logger = logging.getLogger(__name__)

#: Logs one freshly executed candidate: (job, candidate template, inputs, deliverable).
EvalTraceLogger = Callable[[CrewOptimizationJob, str, Dict[str, object], str], None]


class _PromptCandidate(Protocol):
    """The loaded prompt version a candidate is read from."""

    @property
    def template(self) -> str: ...


def _executions_used(run_entry: MutableMapping[str, object]) -> int:
    """How many crew executions this run has spent so far."""
    used = run_entry.get("executions_used", 0)
    return used if isinstance(used, int) else 0


#: The crew-doc fields a candidate document may rewrite on each agent/task.
_CREW_DOC_FIELDS = ("role", "goal", "backstory", "description", "expected_output")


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
        self,
        job: CrewOptimizationJob,
        client: "MlflowClient",
        prompt_uri: str,
        log_eval_trace: EvalTraceLogger,
    ) -> None:
        self._job = job
        self._client = client
        self._prompt_uri = prompt_uri
        self._log_eval_trace = log_eval_trace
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
        candidate: _PromptCandidate,
        run_entry: MutableMapping[str, object],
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
        if _executions_used(run_entry) >= job.max_metric_calls:
            logger.info(
                "Crew optimization execution cap reached "
                "(%s); skipping further executions",
                job.max_metric_calls,
            )
            return ""
        fields = _parse_crew_doc(candidate.template)
        # Malformed candidates never execute — free rejection.
        if fields is None or set(fields) != self._expected_keys:
            return ""
        if run_entry:
            run_entry["executions_used"] = _executions_used(run_entry) + 1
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
            self._log_eval_trace(job, candidate.template, inputs, deliverable)
        return deliverable
