"""Measuring the exemplar experiment: linking trials to runs, and the report.

Generation writes one trial per consult of the library
(``WorkflowRecipeService.record_trial``). This is the read side, run from the
sweep and the effectiveness endpoint: attach each trial to the run its generated
crew became, then compare outcomes per arm.

Mixed into ``WorkflowRecipeService`` rather than composed, so ``service.link_trials``
and ``service.effectiveness`` keep their names. The collaborators it reads are
declared here as ports, not imported, so this module does not pull the execution
and trace services into the recipes import graph.
"""

import statistics
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Protocol, Sequence, TypedDict

from sqlalchemy.ext.asyncio import AsyncSession

from src.models.execution_history import ExecutionHistory
from src.models.workflow_recipe_trial import (
    ARM_CONTROL,
    ARM_EXEMPLAR,
    ARMS,
    WorkflowRecipeTrial,
)
from src.repositories.workflow_recipe_trial_repository import (
    WorkflowRecipeTrialRepository,
)
from src.services.recipes.distil import TraceRow, trace_shape
from src.services.recipes.recipe_settings import (
    configured_min_similarity,
    holdout_fraction,
    mine_batch,
)


class ArmSummary(TypedDict):
    """Outcome rates for one arm (``RecipeArmStats`` on the wire)."""

    generations: int
    linked_runs: int
    completed: int
    completion_rate: Optional[float]
    median_duration_ms: Optional[float]
    median_error_spans: Optional[float]
    median_agents: Optional[float]
    median_tasks: Optional[float]


class EffectivenessReport(TypedDict):
    """The per-arm report (``RecipeEffectiveness`` on the wire)."""

    window_days: int
    generations: int
    with_candidates: int
    with_blessed_candidates: int
    coverage_rate: Optional[float]
    injection_rate: Optional[float]
    holdout_fraction: float
    min_similarity: float
    arms: Dict[str, ArmSummary]
    comparable: bool
    note: str


class RecentRuns(Protocol):
    """The slice of ``RunRecordService`` measurement reads."""

    async def get_recent_runs(
        self, limit: int, status: Optional[str] = None
    ) -> List[ExecutionHistory]: ...


class EventShapes(Protocol):
    """The slice of ``ExecutionTraceService`` measurement reads."""

    async def get_event_shape_by_job_id(self, job_id: str) -> Sequence[TraceRow]: ...


def _median(values: Sequence[int]) -> Optional[float]:
    return round(statistics.median(values), 2) if values else None


class RecipeMeasurementMixin:
    """Trial linking and the effectiveness report for ``WorkflowRecipeService``."""

    session: AsyncSession
    trial_repository: WorkflowRecipeTrialRepository
    execution_service: RecentRuns
    trace_service: EventShapes

    async def link_trials(self, limit: int = 200) -> int:
        """Attach each trial to the run its generated crew produced, if any.

        The join is exact, not fuzzy: a crew execution stores its agents under
        ``agents_yaml`` keys of the form ``agent_<database id>``, and the trial
        holds the ids the generation created. Anything else — matching on prompt
        text, or on timing — would silently attribute the wrong run and quietly
        corrupt the very comparison this exists to make.

        Most trials never link, and that is expected: generated crews get edited,
        abandoned, or merged into a bigger canvas. Returns how many were linked.
        """
        trials = await self.trial_repository.list_unlinked(limit=limit)
        if not trials:
            return 0

        # One scan of recent crew runs, reused across every pending trial —
        # cheaper than a query per trial, and the candidate window is small.
        executions = await self._recent_crew_executions(limit=mine_batch())
        by_agent_id: Dict[str, ExecutionHistory] = {}
        for execution in executions:
            inputs = execution.inputs if isinstance(execution.inputs, dict) else {}
            for key in inputs.get("agents_yaml") or {}:
                agent_id = str(key).removeprefix("agent_")
                # Keep the EARLIEST run for an agent id: that is the first time
                # the generated crew was exercised, before any later editing.
                if agent_id not in by_agent_id:
                    by_agent_id[agent_id] = execution

        linked = 0
        for trial in trials:
            first_run = next(
                (by_agent_id[a] for a in (trial.agent_ids or []) if a in by_agent_id),
                None,
            )
            if first_run is None:
                continue
            # The same shape mining reads (``WorkflowRecipeService._trace_shape``).
            rows = await self.trace_service.get_event_shape_by_job_id(first_run.job_id)
            shape = trace_shape(rows)
            trial.linked_job_id = first_run.job_id
            trial.linked_at = datetime.utcnow()
            trial.outcome_status = first_run.status
            trial.outcome_duration_ms = shape.get("duration_ms")
            trial.outcome_error_spans = shape.get("error_span_count")
            trial.outcome_tool_calls = shape.get("tool_call_count")
            linked += 1

        if linked:
            await self.session.commit()
        return linked

    async def _recent_crew_executions(self, limit: int = 100) -> List[ExecutionHistory]:
        """Recent runs in any terminal or running state.

        Unlike mining, this does NOT filter to COMPLETED — a generation that
        produced a crew which then failed is exactly the outcome the report needs
        to count, and dropping it would leave only successes in both arms.
        """
        return await self.execution_service.get_recent_runs(limit=limit)

    async def effectiveness(
        self, group_ids: List[str], days: int = 30
    ) -> EffectivenessReport:
        """Did injecting exemplars change anything? Reported per arm.

        Read the arms as three populations, not two:
        ``none_available`` is every generation the library had nothing blessed
        for — the baseline the workspace lives with today. ``exemplar`` and
        ``control`` are the comparison, and ONLY that pair is a fair one: both
        had a blessed match available, so they differ in treatment rather than in
        how familiar the request was.

        With no holdout configured the control arm is empty and the report says
        so. That is the honest state — coverage and injection rate are still
        real, but any outcome difference against ``none_available`` is
        confounded by repeat-vs-novel work and is labelled as such.
        """
        since = datetime.utcnow() - timedelta(days=days) if days else None
        trials = await self.trial_repository.list_for_report(group_ids, since=since)

        arms = {
            arm: self._summarize_arm([t for t in trials if t.arm == arm])
            for arm in ARMS
        }
        total = len(trials)
        with_candidates = sum(1 for t in trials if (t.candidate_count or 0) > 0)
        with_blessed = sum(1 for t in trials if (t.blessed_count or 0) > 0)

        return {
            "window_days": days,
            "generations": total,
            # Coverage answers "does the library know anything about what people
            # ask?" — the ceiling on how much this feature could ever matter.
            "with_candidates": with_candidates,
            "with_blessed_candidates": with_blessed,
            "coverage_rate": round(with_candidates / total, 4) if total else None,
            "injection_rate": (
                round(arms[ARM_EXEMPLAR]["generations"] / total, 4) if total else None
            ),
            "holdout_fraction": holdout_fraction(),
            "min_similarity": configured_min_similarity(),
            "arms": arms,
            "comparable": (
                arms[ARM_EXEMPLAR]["generations"] > 0
                and arms[ARM_CONTROL]["generations"] > 0
            ),
            "note": (
                "exemplar vs control is the only unconfounded comparison; "
                "none_available is repeat-vs-novel work and differs for reasons "
                "that have nothing to do with exemplars"
            ),
        }

    @staticmethod
    def _summarize_arm(trials: Sequence[WorkflowRecipeTrial]) -> ArmSummary:
        """Outcome rates for one arm. Rates are over LINKED trials only.

        Dividing completions by all trials would count "never run" as "did not
        complete", which is not a failure of the crew — the user simply never
        pressed go. The linked count is reported alongside so a rate computed on
        three runs is visibly a rate computed on three runs.
        """
        linked = [t for t in trials if t.linked_job_id]
        completed = [
            t for t in linked if (t.outcome_status or "").upper() == "COMPLETED"
        ]
        durations = [t.outcome_duration_ms for t in linked if t.outcome_duration_ms]
        errors = [
            t.outcome_error_spans for t in linked if t.outcome_error_spans is not None
        ]
        agents = [t.agent_count for t in trials if t.agent_count is not None]
        tasks = [t.task_count for t in trials if t.task_count is not None]

        return {
            "generations": len(trials),
            "linked_runs": len(linked),
            "completed": len(completed),
            "completion_rate": (
                round(len(completed) / len(linked), 4) if linked else None
            ),
            "median_duration_ms": _median(durations),
            "median_error_spans": _median(errors),
            "median_agents": _median(agents),
            "median_tasks": _median(tasks),
        }
