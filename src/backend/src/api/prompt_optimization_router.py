"""
API router for prompt optimization operations.

Endpoints for running GEPA-based optimization of seeded prompt
templates: start a background run, poll its status, and apply a
completed proposal as a group-scoped template override.
"""

import logging
from dataclasses import asdict
from typing import Any, Dict, Optional

from fastapi import APIRouter

from src.core.exceptions import BadRequestError, ForbiddenError, NotFoundError
from src.dependencies.providers import GroupContextDep, SessionDep
from src.schemas.prompt_optimization import (
    BuiltinJudgeInfo,
    BuiltinJudgeList,
    CrewLabelsInfo,
    CrewOptimizationRequest,
    PromptOptimizationApplyResponse,
    PromptOptimizationRequest,
    PromptOptimizationRevertResponse,
    PromptOptimizationRunList,
    PromptOptimizationRunStatus,
    PromptOptimizationStartResponse,
)
from src.services.prompt_optimization.builtin_judges import catalog as builtin_catalog
from src.services.prompt_optimization.service import PromptOptimizationService
from src.utils.permissions import check_role_in_context
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/prompt-optimization",
    tags=["prompt optimization"],
    responses={404: {"description": "Not found"}},
)


def _require_author(group_context: GroupContext) -> None:
    """Optimization rewrites the prompts a crew runs with, so it is an authoring
    action, not an operational one — editors and admins only.

    Operators may run a crew and read its results; letting them optimize would
    let them change what every later run of that crew says, which is exactly the
    edit right they do not have.
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can optimize prompts")


def _publish_user_context(group_context: Optional[GroupContext]) -> None:
    # CRITICAL: publish the request's group + user token to UserContext so
    # LLMManager resolves auth the same way the dispatcher does (OBO for
    # OpenAI-protocol models). The background task inherits this context via
    # asyncio.create_task. Mirrors task_generation_router's suggest_guardrail.
    from src.utils.user_context import UserContext

    if group_context:
        UserContext.set_group_context(group_context)
        if group_context.access_token:
            UserContext.set_user_token(group_context.access_token)


@router.post("/optimize", response_model=PromptOptimizationStartResponse)
async def start_optimization(
    request: PromptOptimizationRequest,
    group_context: GroupContextDep,
    session: SessionDep,
) -> PromptOptimizationStartResponse:
    """
    Start a prompt optimization run in the background.

    Training examples come from the request (`examples`) or are mined from the
    template's logged LLM interactions. Returns a run_id to poll. The proposed
    template is NOT applied automatically — review it via the status endpoint
    and apply explicitly.
    """
    _require_author(group_context)
    _publish_user_context(group_context)
    service = PromptOptimizationService(session)
    try:
        result = await service.start_optimization(request, group_context)
    except ValueError as e:
        raise BadRequestError(str(e)) from e
    return PromptOptimizationStartResponse(**result)


@router.post("/optimize-crew", response_model=PromptOptimizationStartResponse)
async def start_crew_optimization(
    request: CrewOptimizationRequest,
    group_context: GroupContextDep,
    session: SessionDep,
) -> PromptOptimizationStartResponse:
    """
    Start GEPA optimization of a saved crew's prompt fields in the background.

    EXPENSIVE: every evaluation executes the crew for real (tools included) and
    judges the final deliverable — max_metric_calls bounds the number of crew
    executions. The proposal is NOT applied automatically.
    """
    _require_author(group_context)
    _publish_user_context(group_context)
    service = PromptOptimizationService(session)
    try:
        result = await service.start_crew_optimization(request, group_context)
    except ValueError as e:
        raise BadRequestError(str(e)) from e
    return PromptOptimizationStartResponse(**result)


@router.get("/crew-evals/{crew_id}", response_model=None)
async def list_crew_evals(
    crew_id: str, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """List a crew's optimization-evaluation answers (local MLflow traces) so
    they can be graded in-app. Empty when local MLflow mode is not enabled."""
    service = PromptOptimizationService(session)
    return {"evals": await service.list_crew_evals(crew_id, group_context)}


@router.get("/crew-labels/{crew_id}", response_model=CrewLabelsInfo)
async def get_crew_labels(
    crew_id: str, group_context: GroupContextDep, session: SessionDep
) -> CrewLabelsInfo:
    """The crew's confirmed labels (what its deliverable must contain), plus
    the human expectation notes offered as suggestions. Suggestions are never
    used until the user confirms one; the labels a run uses are the ones its
    start request carries."""
    service = PromptOptimizationService(session)
    return await service.get_crew_labels(crew_id, group_context)


@router.post("/crew-evals/{trace_id}/feedback", response_model=None)
async def add_eval_feedback(
    trace_id: str, body: dict, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Attach a human grade (0-10, Feedback) and/or an expectation (ground
    truth of what the answer SHOULD contain) to an evaluation answer.

    Stored as MLflow assessments on the trace; the next optimization run folds
    both into the judge's rubric.
    """
    service = PromptOptimizationService(session)
    value = body.get("value")
    if value is not None:
        try:
            value = float(value)
        except (TypeError, ValueError) as e:
            raise BadRequestError("Feedback 'value' must be a number 0-10") from e
    try:
        ok = await service.add_eval_feedback(
            trace_id,
            value,
            body.get("comment"),
            body.get("expectation"),
            group_context,
            judge=(str(body.get("judge") or "").strip() or None),
        )
    except ValueError as e:
        raise BadRequestError(str(e)) from e
    return {"ok": ok}


@router.get("/judges", response_model=None)
async def list_judges(
    group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """List the judges in the MLflow prompt registry."""
    service = PromptOptimizationService(session)
    try:
        return {"judges": await service.list_judges(group_context)}
    except ValueError as e:
        raise BadRequestError(str(e)) from e


@router.get("/judges/registry", response_model=None)
async def judge_registry_info(
    group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Where this workspace's judges live (kind, location, UI url) — or why
    no registry resolves. Lets the Optimize dialog show the reason instead of
    an empty judge list."""
    return await PromptOptimizationService(session).judge_registry_info(group_context)


@router.get("/judges/builtin", response_model=BuiltinJudgeList)
async def list_builtin_judges(group_context: GroupContextDep) -> BuiltinJudgeList:
    """The MLflow built-in judges a crew optimization run can select, with
    whether the installed MLflow provides each. Read-only and not tenant data
    (a static catalog), so any member may read it, like the judge list."""
    entries = await builtin_catalog.list_with_availability()
    return BuiltinJudgeList(
        judges=[
            BuiltinJudgeInfo(**asdict(judge), available=available)
            for judge, available in entries
        ]
    )


@router.post("/judges", response_model=None)
async def create_judge(
    body: dict, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Create + register an LLM judge from Kasal: {name, instructions, model?}.

    Registered judges automatically participate in crew-optimization scoring.
    """
    _publish_user_context(group_context)
    service = PromptOptimizationService(session)
    try:
        result = await service.create_judge(
            name=str(body.get("name") or ""),
            instructions=str(body.get("instructions") or ""),
            model=body.get("model"),
            crew_id=body.get("crew_id"),
            group_context=group_context,
        )
    except ValueError as e:
        raise BadRequestError(str(e)) from e
    return result


@router.post("/judges/{name}/assign", response_model=None)
async def assign_judge(
    name: str, body: dict, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Assign a shared library judge to a crew: {crew_id}. The crew's runs use
    only its assigned judges."""
    service = PromptOptimizationService(session)
    crew_id = str(body.get("crew_id") or "")
    if not crew_id:
        raise BadRequestError("crew_id is required")
    try:
        return await service.assign_judge(name, crew_id, group_context)
    except ValueError as e:
        raise BadRequestError(str(e)) from e


@router.post("/judges/{name}/align", response_model=None)
async def align_judge(
    name: str, body: dict, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """MemAlign: align a crew's judge to the human grades on its evaluation
    answers: {crew_id}. Distils with the judge's own model, and registers the
    aligned judge as the next version under the same name, so the crew's next
    optimization run scores with it."""
    service = PromptOptimizationService(session)
    crew_id = str(body.get("crew_id") or "")
    if not crew_id:
        raise BadRequestError("crew_id is required")
    try:
        return await service.align_judge(name, crew_id, group_context)
    except ValueError as e:
        raise BadRequestError(str(e)) from e


@router.put("/judges/{name}", response_model=None)
async def update_judge(
    name: str, body: dict, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Update a judge's instructions and/or model: {instructions?, model?}.

    `name` is the full registry name; editing a crew-scoped copy changes what
    that crew's runs use, editing a library judge leaves assigned copies as-is.
    """
    _publish_user_context(group_context)
    service = PromptOptimizationService(session)
    try:
        return await service.update_judge(
            name=name,
            instructions=body.get("instructions"),
            model=body.get("model"),
            group_context=group_context,
        )
    except ValueError as e:
        raise BadRequestError(str(e)) from e


@router.delete("/judges/{name}", response_model=None)
async def delete_judge(
    name: str, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Delete a registered LLM judge by name."""
    service = PromptOptimizationService(session)
    try:
        ok = await service.delete_judge(name, group_context)
    except ValueError as e:
        raise BadRequestError(str(e)) from e
    return {"ok": ok}


@router.get("/runs", response_model=PromptOptimizationRunList)
async def list_runs(
    group_context: GroupContextDep, session: SessionDep
) -> PromptOptimizationRunList:
    """List recent optimization runs for the caller's group.

    Runs are read from the durable `prompt_optimization_runs` table, so they
    survive a backend restart; in-flight progress counters are overlaid from
    the running task.
    """
    service = PromptOptimizationService(session)
    return PromptOptimizationRunList(
        runs=[
            PromptOptimizationRunStatus(**r)
            for r in await service.list_runs(group_context)
        ]
    )


@router.get("/runs/{run_id}", response_model=PromptOptimizationRunStatus)
async def get_run(
    run_id: str, group_context: GroupContextDep, session: SessionDep
) -> PromptOptimizationRunStatus:
    """Get the status/result of an optimization run, including the proposed template."""
    service = PromptOptimizationService(session)
    run = await service.get_run(run_id, group_context)
    if run is None:
        raise NotFoundError(f"Optimization run '{run_id}' not found")
    return PromptOptimizationRunStatus(**run)


@router.post("/runs/{run_id}/cancel", response_model=None)
async def cancel_run(
    run_id: str, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Request a running optimization to stop (honored before the next crew
    execution; an in-flight execution finishes first)."""
    service = PromptOptimizationService(session)
    try:
        return await service.cancel_run(run_id, group_context)
    except ValueError as e:
        raise NotFoundError(str(e)) from e


@router.delete("/runs/{run_id}", response_model=None)
async def delete_run(
    run_id: str, group_context: GroupContextDep, session: SessionDep
) -> Dict[str, Any]:
    """Delete a run's record so it stops blocking new runs (e.g. a pending run
    orphaned by a restart). Cancels an in-process task first if still active."""
    service = PromptOptimizationService(session)
    return await service.delete_run(run_id, group_context)


@router.post("/runs/{run_id}/apply", response_model=PromptOptimizationApplyResponse)
async def apply_run(
    run_id: str, group_context: GroupContextDep, session: SessionDep
) -> PromptOptimizationApplyResponse:
    """
    Apply a completed run's proposal.

    Template runs: written as a group-scoped override — the base template row is
    never mutated (the seeder overwrites base rows on startup). Crew runs: the
    optimized role/goal/backstory/description/expected_output are written onto
    the crew's agent and task rows.

    Either way a BEFORE-IMAGE of every field this touches is recorded on the
    run first, so `POST /runs/{run_id}/revert` can undo it.
    """
    _require_author(group_context)
    service = PromptOptimizationService(session)
    try:
        result = await service.apply_run(run_id, group_context)
    except ValueError as e:
        raise NotFoundError(str(e)) from e
    return PromptOptimizationApplyResponse(**result)


@router.post("/runs/{run_id}/revert", response_model=PromptOptimizationRevertResponse)
async def revert_run(
    run_id: str, group_context: GroupContextDep, session: SessionDep
) -> PromptOptimizationRevertResponse:
    """
    Undo an applied run by restoring the before-image taken at apply time.

    Matters most for crew runs: crew-level optimization gain inverts with team
    size (measured positive at 2 agents, negative at 10), so a proposal that
    scored well can degrade a large crew in practice. The before-image is
    consumed by the revert — a second revert would restore a stale snapshot
    over any edits made since.
    """
    _require_author(group_context)
    service = PromptOptimizationService(session)
    try:
        result = await service.revert_run(run_id, group_context)
    except ValueError as e:
        raise NotFoundError(str(e)) from e
    return PromptOptimizationRevertResponse(**result)
