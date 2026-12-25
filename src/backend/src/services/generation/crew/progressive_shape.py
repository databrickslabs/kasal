"""Make the LLM's plan fit the caps and be runnable, before anything is saved.

The plan is mutated in place (task ``assigned_agent`` and ``context`` are
rewritten), because the same dict objects go out to the client in
``plan_ready``. Each step below is one rule the plan must satisfy:
truncate to the caps, give an empty plan one responder, re-point orphaned
tasks, drop agents with no task, and chain a sequential plan.
"""

import logging
from typing import List, Tuple

from src.services.generation.crew.progressive_caps import GenerationCaps
from src.services.generation.crew.progressive_state import PlanItem

logger = logging.getLogger(__name__)


def _truncate(
    items: List[PlanItem],
    limit: int,
    process_type: str,
    generation_id: str,
    noun: str,
) -> List[PlanItem]:
    """Last resort when the LLM still exceeds a cap.

    A single-step sequential plan keeps the LAST item: the final step produces
    the user's deliverable (the dashboard builder, not the scraper). Otherwise
    the first ``limit`` items are kept.
    """
    if len(items) <= limit:
        return items
    logger.warning(
        "PROGRESSIVE [%s]: Truncating %s from %d to %d",
        generation_id,
        noun,
        len(items),
        limit,
    )
    if limit == 1 and process_type == "sequential":
        return items[-1:]
    return items[:limit]


def _single_responder() -> Tuple[List[PlanItem], List[PlanItem]]:
    """An empty plan means "nothing to build": answer with one responder.

    A greeting has no action verbs to become tasks, so an empty plan is the
    planner saying the message was conversational. The chat fast path uses the
    same single-responder shape.
    """
    agents: List[PlanItem] = [{"name": "Assistant"}]
    tasks: List[PlanItem] = [
        {
            "name": "Chat response",
            "assigned_agent": "Assistant",
            "context": [],
        }
    ]
    return agents, tasks


def _reassign_orphan_tasks(
    plan_agents: List[PlanItem], plan_tasks: List[PlanItem]
) -> None:
    """Point tasks at a real agent and drop context refs to truncated tasks."""
    valid_agent_names = {agent.get("name") for agent in plan_agents}
    valid_task_names = {task.get("name") for task in plan_tasks}
    for task in plan_tasks:
        if task.get("assigned_agent") not in valid_agent_names:
            task["assigned_agent"] = plan_agents[0].get("name", "")
        context = task.get("context")
        if context:
            # A context that is not a list names no task (the old filter iterated
            # a string's characters, which never names one either).
            refs = context if isinstance(context, list) else []
            task["context"] = [ref for ref in refs if ref in valid_task_names]


def _drop_orphan_agents(
    plan_agents: List[PlanItem], plan_tasks: List[PlanItem], generation_id: str
) -> List[PlanItem]:
    """Remove agents no task is assigned to: each would be deleted again later."""
    assigned_agents = {task.get("assigned_agent") for task in plan_tasks}
    orphan_agents = [a for a in plan_agents if a.get("name") not in assigned_agents]
    if not orphan_agents:
        return plan_agents
    orphan_names = [agent.get("name") for agent in orphan_agents]
    logger.warning(
        "PROGRESSIVE [%s]: Removing %d orphan agent(s) with no tasks: %s",
        generation_id,
        len(orphan_agents),
        orphan_names,
    )
    return [a for a in plan_agents if a.get("name") in assigned_agents]


def _chain_sequential(plan_tasks: List[PlanItem], generation_id: str) -> None:
    """A sequential plan depends on the previous task unless it says otherwise."""
    for i, task in enumerate(plan_tasks):
        if i > 0 and not task.get("context"):
            prev_name = plan_tasks[i - 1].get("name", "")
            if prev_name:
                task["context"] = [prev_name]
                logger.info(
                    "PROGRESSIVE [%s]: Auto-chained task '%s' → depends on '%s'",
                    generation_id,
                    task.get("name"),
                    prev_name,
                )


def shape_plan(
    plan_agents: List[PlanItem],
    plan_tasks: List[PlanItem],
    process_type: str,
    caps: GenerationCaps,
    generation_id: str,
) -> Tuple[List[PlanItem], List[PlanItem], str]:
    """Return ``(agents, tasks, process_type)`` for a plan that obeys the caps."""
    plan_agents = _truncate(
        plan_agents, caps.max_agents, process_type, generation_id, "agents"
    )
    plan_tasks = _truncate(
        plan_tasks, caps.max_tasks, process_type, generation_id, "tasks"
    )
    if not plan_agents or not plan_tasks:
        logger.info(
            "PROGRESSIVE [%s]: empty plan — degrading to a single responder",
            generation_id,
        )
        plan_agents, plan_tasks = _single_responder()
        process_type = "sequential"

    _reassign_orphan_tasks(plan_agents, plan_tasks)
    plan_agents = _drop_orphan_agents(plan_agents, plan_tasks, generation_id)
    if process_type == "sequential":
        _chain_sequential(plan_tasks, generation_id)
    return plan_agents, plan_tasks, process_type
