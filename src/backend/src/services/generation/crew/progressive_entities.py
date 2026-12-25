"""Generate and save one agent or task of a streamed crew.

Every step writes through the run's PRIVATE session and commits it before it
returns, so an agent is committed before the tasks that reference it (the
task-to-agent foreign key depends on that order). The steps raise on failure.
The per-entity error handling, the rollback and the ``entity_error`` event are
owned by ``progressive.py``, which is also where the events are sent.
"""

from typing import List, Tuple

from src.schemas.task_generation import TaskGenerationRequest
from src.services.generation.crew.progressive_state import (
    PlanItem,
    ProgressiveRun,
    Record,
    text_field,
)
from src.services.generation.crew.progressive_tasks import (
    ancestor_tool_ids,
    build_agent_data,
    build_fallback_task_data,
    build_task_data,
    find_agent_context,
    resolve_agent_id,
    task_brief,
    task_tool_ids,
)


async def persist_agent(
    run: ProgressiveRun, agent_name: str, agent_role: str
) -> Record:
    """Generate one agent's configuration, save it, and commit."""
    prompt = (
        f"Create an agent named '{agent_name}' with role "
        f"'{agent_role}' for a crew that: {run.request.prompt}"
    )
    agent_config = await run.agent_gen_service.generate_agent(
        prompt_text=prompt,
        model=run.model,
        tools=[],
        group_context=run.group_context,
    )
    agent_data = build_agent_data(
        agent_config, agent_name, agent_role, run.model, run.has_memory
    )
    saved = await run.repo.create_single_agent(agent_data, run.group_context)
    await run.session.commit()
    return saved


async def generate_planned_task(
    run: ProgressiveRun, task_plan: PlanItem, task_name: str
) -> Tuple[Record, List[str]]:
    """Write one planned task with the LLM, save it, commit, and return its tool ids.

    The tool ids are returned so the caller can decide whether the task needs a
    Genie space to be chosen.
    """
    task_request = TaskGenerationRequest(
        text=task_brief(task_plan, task_name, run.request.prompt),
        model=run.model,
        agent=find_agent_context(task_plan, run.agent_results),
        available_tools=run.tools.available_for_llm or None,
    )
    task_response = await run.task_gen_service.generate_task(
        task_request, run.group_context
    )

    agent_id = resolve_agent_id(task_plan, run.agent_results)
    tool_ids = task_tool_ids(
        task_response.tools,
        run.tools.name_to_id,
        ancestor_tool_ids(task_plan, run.plan.tasks, run.tools_by_task),
    )
    run.tools_by_task[text_field(task_plan, "name")] = tool_ids

    task_data = build_task_data(task_response, task_plan, tool_ids)
    saved = await run.repo.create_single_task(task_data, agent_id, run.group_context)
    await run.session.commit()
    return saved, tool_ids


async def persist_fallback_task(
    run: ProgressiveRun, task_plan: PlanItem, task_name: str
) -> Record:
    """Save a synthesized task (no LLM call) so the crew stays runnable."""
    agent_id = resolve_agent_id(task_plan, run.agent_results)
    task_data = build_fallback_task_data(task_name, run.request.prompt, task_plan)
    saved = await run.repo.create_single_task(task_data, agent_id, run.group_context)
    await run.session.commit()
    return saved
