"""Streaming crew generation (``POST /crew/create-crew-streaming``).

Plan first, then agents, then tasks, broadcasting SSE as each entity lands.
This is the path BOTH the canvas chat input and ChatMode use.

It runs as a background task after the HTTP response is already sent, so the
request-scoped session is closed by then — every database touch here opens a
session of its own, on a PRIVATE connection.

This module is the outline. It decides the order of the phases, and it holds
every session choice, every SSE event and every broad ``except``. The steps
themselves are in the sibling ``progressive_*`` modules.
"""

import logging
import traceback
from contextlib import AbstractAsyncContextManager, nullcontext
from typing import Any, ContextManager, Dict, List, Optional, Tuple

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError, KasalError
from src.core.llm.robust_json import robust_json_parser
from src.core.sse_manager import SSEEvent, sse_manager
from src.db.lakebase_instance import lakebase_instance_from_config
from src.repositories.crew_generator_repository import CrewGeneratorRepository
from src.repositories.log_repository import LLMLogRepository
from src.schemas.crew import CrewPlan, CrewStreamingRequest
from src.schemas.genie import GenieSpace
from src.services.catalog.templates import TemplateService
from src.services.execution.logs.llm_log_service import LLMLogService
from src.services.generation.agents import AgentGenerationService
from src.services.generation.crew.host import CrewGenerationBase
from src.services.generation.crew.progressive_caps import (
    compute_caps,
    is_chat_answer_run,
)
from src.services.generation.crew.progressive_entities import (
    generate_planned_task,
    persist_agent,
    persist_fallback_task,
)
from src.services.generation.crew.progressive_prompt import (
    PLAN_OUTLINE_PREFIX,
    plan_constraints,
    plan_messages,
    plan_user_message,
)
from src.services.generation.crew.progressive_shape import shape_plan
from src.services.generation.crew.progressive_state import (
    GenerationContext,
    IndexedTask,
    PlanInput,
    PlanItem,
    PlanResult,
    ProgressiveRun,
    Record,
    ToolContext,
    as_text,
    str_list,
    text_field,
)
from src.services.generation.crew.progressive_tasks import (
    ancestor_tool_ids,
    find_agent_context,
    resolve_agent_id,
    task_brief,
    task_tool_ids,
)
from src.services.generation.mcp_assignment import (
    assign_mcps_to_tasks,
    describe_selected_mcps,
)
from src.services.generation.tasks import TaskGenerationService
from src.services.llm.manager import LLMManager
from src.services.tools.tool_service import ToolService
from src.utils.model_config import DEFAULT_ENGINE_MODEL
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)


async def _broadcast(generation_id: str, event: str, data: Dict[str, object]) -> None:
    """Send one SSE event on the generation's job channel."""
    await sse_manager.broadcast_to_job(generation_id, SSEEvent(data=data, event=event))


def _trace_context(
    request: CrewStreamingRequest, mlflow_enabled: bool
) -> ContextManager[object]:
    """The root trace span for the generation, or a no-op when tracing is off."""
    if not mlflow_enabled:
        return nullcontext()
    try:
        from src.services.mlflow.tracing import start_root_trace

        return start_root_trace(
            "crew_generation",
            inputs={
                "prompt": request.prompt,
                "model": request.model or "default",
            },
        )
    except Exception:
        return nullcontext()


def _set_trace_outputs(root_span: object, data: Dict[str, object]) -> None:
    """Populate the trace response, which otherwise shows null."""
    try:
        from src.services.otel_tracing.mlflow_parent_setup import (
            set_root_span_outputs,
        )

        set_root_span_outputs(root_span, data)
    except Exception as exc:
        logger.debug("Could not set the root span outputs: %s", exc)


def _group_tasks(
    plan_tasks: List[PlanItem],
) -> Tuple[Dict[str, List[IndexedTask]], List[IndexedTask]]:
    """Split the plan's tasks by assigned agent (lower-cased), plus the unassigned ones.

    Each task keeps its position in the plan.
    """
    tasks_by_agent: Dict[str, List[IndexedTask]] = {}
    unassigned: List[IndexedTask] = []
    for index, task_plan in enumerate(plan_tasks):
        assigned = text_field(task_plan, "assigned_agent")
        if assigned:
            tasks_by_agent.setdefault(assigned.lower(), []).append((index, task_plan))
        else:
            unassigned.append((index, task_plan))
    return tasks_by_agent, unassigned


class ProgressiveGenerationMixin(CrewGenerationBase):
    """Streaming crew generation (``POST /crew/create-crew-streaming``).

    Plan first, then agents, then tasks, broadcasting SSE as each entity lands.
    This is the path BOTH the canvas chat input and ChatMode use.

    It runs as a background task after the HTTP response is already sent, so the
    request-scoped session is closed by then — every database touch here opens a
    session of its own, on a PRIVATE connection."""

    # The pure helpers, reachable on the class as they always were.
    _find_agent_context = staticmethod(find_agent_context)
    _task_brief = staticmethod(task_brief)
    _ancestor_tool_ids = staticmethod(ancestor_tool_ids)
    _task_tool_ids = staticmethod(task_tool_ids)
    _resolve_agent_id = staticmethod(resolve_agent_id)

    async def create_crew_progressive(
        self,
        request: CrewStreamingRequest,
        group_context: Optional[GroupContext],
        generation_id: str,
        mlflow_enabled: bool = False,
    ) -> None:
        """
        Progressively generate a crew, broadcasting SSE events as each entity
        is created.

        Phase 1 — Plan: Fast LLM call returning agent names/roles + task names.
        Phase 2 — Agent details: Reuse AgentGenerationService per agent.
        Phase 3 — Task details: Reuse TaskGenerationService per task.

        IMPORTANT: This method runs as a background task after the HTTP response
        has already been sent. The request-scoped DB session is closed by then,
        so all database work uses an independent session created here.
        """
        # A child task has a different current_task(), so every
        # routed_scoped_session() below opens its own session rather than reusing
        # the request's (already-closed) one.
        with _trace_context(request, mlflow_enabled) as root_span:
            try:
                # ChatMode 'chat' answer mode runs a SINGLE Agent.kickoff_async.
                # The bespoke plan + agent + task LLM generations would add ~3
                # round-trips for what is a default assistant answering the user's
                # message, so skip them: the chat fast path runs directly.
                if is_chat_answer_run(request):
                    await self._run_chat_fast_path(
                        request, group_context, generation_id, root_span
                    )
                    return
                await self._generate_crew(
                    request, group_context, generation_id, root_span
                )
            except Exception as e:
                logger.error("PROGRESSIVE [%s]: Unexpected error: %s", generation_id, e)
                logger.error(traceback.format_exc())
                await _broadcast(
                    generation_id,
                    "generation_failed",
                    {
                        "type": "generation_failed",
                        "status": "failed",
                        "error": str(e),
                    },
                )

    async def _generate_crew(
        self,
        request: CrewStreamingRequest,
        group_context: Optional[GroupContext],
        generation_id: str,
        root_span: object,
    ) -> None:
        """Plan, persist and finish one generation. Returns early when planning fails."""
        model = request.model or DEFAULT_ENGINE_MODEL
        caps = compute_caps(request, generation_id)
        logger.info(
            "PROGRESSIVE [%s]: Phase 1 — Planning (max %d agents, %d tasks)",
            generation_id,
            caps.max_agents,
            caps.max_tasks,
        )
        # Crews this workspace already built and a human marked good. The PLAN
        # call is where they belong: it decides the shape, which is what a past
        # crew is evidence about.
        recipe_decision = await self._recipe_decision_isolated(request, group_context)
        if recipe_decision is not None and recipe_decision.injected_labels:
            logger.info(
                "PROGRESSIVE [%s]: reusing %d curated recipe(s)",
                generation_id,
                len(recipe_decision.injected_labels),
            )
        ctx = GenerationContext(
            request=request,
            group_context=group_context,
            generation_id=generation_id,
            model=model,
            caps=caps,
            recipe_decision=recipe_decision,
        )
        plan = await self._plan_phase(ctx)
        if plan is None:
            return
        run = await self._persist_plan(ctx, plan)
        await self._finish_generation(ctx, run, root_span)

    async def _plan_phase(self, ctx: GenerationContext) -> Optional[PlanResult]:
        """Plan the crew, shape it to the caps, and announce it. None when planning fails."""
        generation_id = ctx.generation_id
        try:
            mcp_capabilities = await describe_selected_mcps(
                ctx.request.mcp_servers if not ctx.request.auto_execute else [],
                ctx.group_context,
            )
            raw_plan = await self._generate_crew_plan(
                ctx.request,
                ctx.group_context,
                ctx.model,
                PlanInput(
                    caps=ctx.caps,
                    exemplars=(ctx.recipe_decision.text if ctx.recipe_decision else ""),
                    mcp_capabilities=mcp_capabilities,
                ),
            )
        except Exception as e:
            logger.error("PROGRESSIVE [%s]: Planning failed: %s", generation_id, e)
            await _broadcast(
                generation_id,
                "generation_failed",
                {"type": "generation_failed", "error": str(e)},
            )
            return None

        # Passed through as the LLM returned it: plan_ready carries it to the client.
        complexity = raw_plan.get("complexity", "standard")
        agents, tasks, process_type = shape_plan(
            raw_plan.get("agents", []),
            raw_plan.get("tasks", []),
            raw_plan.get("process_type", "sequential"),
            ctx.caps,
            generation_id,
        )
        logger.info(
            "PROGRESSIVE [%s]: Plan — complexity=%s, process=%s, %d agents, %d tasks",
            generation_id,
            complexity,
            process_type,
            len(agents),
            len(tasks),
        )

        assignments = await assign_mcps_to_tasks(
            {str(i): task for i, task in enumerate(tasks)},
            mcp_capabilities,
            ctx.model,
        )
        for i, task in enumerate(tasks):
            task["mcp_servers"] = assignments.get(str(i), [])

        await _broadcast(
            generation_id,
            "plan_ready",
            {
                "type": "plan_ready",
                "agents": agents,
                "tasks": tasks,
                "process_type": process_type,
                "complexity": complexity,
            },
        )
        return PlanResult(
            agents=agents,
            tasks=tasks,
            process_type=process_type,
            complexity=complexity,
            mcp_capabilities=mcp_capabilities,
        )

    async def _open_generation_session(
        self,
    ) -> AbstractAsyncContextManager[AsyncSession]:
        """The private session the agent and task phases commit on.

        The request-scoped session is already closed by FastAPI DI, so this
        opens a standalone one. It routes to Lakebase when enabled, matching
        ``get_smart_db_session()``, so reads and writes hit the same database.
        On SQLite it is a PRIVATE connection (``get_isolated_db_session``) rather
        than the shared StaticPool one: this flow commits an agent, then makes a
        seconds-long LLM call, then inserts a task referencing it, and on a
        shared connection a concurrent commit or rollback in that window can
        discard the committed agent and fail the task's agent_id foreign key.
        """
        from src.db.database_router import (
            get_lakebase_config_from_db,
            is_lakebase_enabled,
        )
        from src.db.lakebase_session import get_lakebase_session
        from src.db.session import get_isolated_db_session

        if await is_lakebase_enabled():
            lb_config = await get_lakebase_config_from_db()
            return get_lakebase_session(lakebase_instance_from_config(lb_config))
        return get_isolated_db_session()

    async def _persist_plan(
        self, ctx: GenerationContext, plan: PlanResult
    ) -> ProgressiveRun:
        """Save the agents and tasks of the plan, then resolve their dependencies."""
        run: ProgressiveRun
        async with await self._open_generation_session() as session:
            try:
                run = await self._prepare_run(ctx, plan, session)
                await self._run_agent_phase(run)
                await self._run_unassigned_phase(run)
                await self._run_fallback_phase(run)
                await self._resolve_progressive_dependencies(
                    run.task_results, ctx.generation_id, run.repo
                )
                await session.commit()
            except Exception:
                await session.rollback()
                raise
        return run

    async def _prepare_run(
        self, ctx: GenerationContext, plan: PlanResult, session: AsyncSession
    ) -> ProgressiveRun:
        """Build the services and the per-generation state on the private session."""
        repo = CrewGeneratorRepository(session)
        agent_gen_service = AgentGenerationService(session)
        task_gen_service = TaskGenerationService(session)

        tools = await self._resolve_workspace_tools(
            ctx.request, session, ctx.generation_id
        )
        tool_id_to_title = {
            tool_id: title for title, tool_id in tools.name_to_id.items()
        }
        tasks_by_agent, unassigned = _group_tasks(plan.tasks)
        logger.info(
            "PROGRESSIVE [%s]: Interleaved agent→task generation", ctx.generation_id
        )
        # Without a persistent memory backend, memory is disabled on the generated
        # agents (see build_agent_data).
        has_memory = await self._has_persistent_memory_backend(
            session, ctx.group_context
        )
        logger.info(
            "PROGRESSIVE [%s]: persistent memory backend present = %s",
            ctx.generation_id,
            has_memory,
        )
        return ProgressiveRun(
            generation_id=ctx.generation_id,
            request=ctx.request,
            group_context=ctx.group_context,
            model=ctx.model,
            session=session,
            repo=repo,
            agent_gen_service=agent_gen_service,
            task_gen_service=task_gen_service,
            plan=plan,
            tools=tools,
            has_memory=has_memory,
            recipe_decision=ctx.recipe_decision,
            tool_id_to_title=tool_id_to_title,
            tasks_by_agent=tasks_by_agent,
            unassigned_tasks=unassigned,
        )

    async def _resolve_workspace_tools(
        self,
        request: CrewStreamingRequest,
        session: AsyncSession,
        generation_id: str,
    ) -> ToolContext:
        """The workspace tools the plan may assign. A failure continues without tools."""
        tools = ToolContext()
        if not request.tools:
            return tools
        try:
            tool_service = ToolService(session)
            tools_with_details = await self._get_tool_details(
                request.tools, tool_service
            )
            tools.name_to_id = self._create_tool_name_to_id_map(tools_with_details)
            tools.available_for_llm = [
                {
                    "name": t.get("title") or t.get("name", ""),
                    "description": t.get("description", ""),
                }
                for t in tools_with_details
                if t.get("title") or t.get("name")
            ]
            logger.info(
                "PROGRESSIVE [%s]: Resolved %d workspace tools",
                generation_id,
                len(tools.available_for_llm),
            )
        except Exception as e:
            logger.warning(
                "PROGRESSIVE [%s]: Tool resolution failed, continuing without tools: %s",
                generation_id,
                e,
            )
        return tools

    async def _run_agent_phase(self, run: ProgressiveRun) -> None:
        """Agent → its tasks → next agent → its tasks, so each task sees its agent."""
        for i, agent_plan in enumerate(run.plan.agents):
            agent_name = text_field(agent_plan, "name", f"Agent {i + 1}")
            agent_role = text_field(agent_plan, "role", "Specialist")
            if not await self._try_persist_agent(run, i, agent_name, agent_role):
                # A failed agent takes its tasks with it (as it always has).
                continue
            for index, task_plan in run.tasks_by_agent.get(agent_name.lower(), []):
                await self._run_planned_task(run, index, task_plan, fallback=False)

    async def _try_persist_agent(
        self, run: ProgressiveRun, index: int, agent_name: str, agent_role: str
    ) -> bool:
        """Save one agent, or report it as an ``entity_error``. True when saved."""
        generation_id = run.generation_id
        try:
            saved = await persist_agent(run, agent_name, agent_role)
            run.agent_results.append(saved)
            await _broadcast(
                generation_id,
                "agent_detail",
                {"type": "agent_detail", "index": index, "agent": saved},
            )
            logger.info(
                "PROGRESSIVE [%s]: Agent %d/%d done — %s",
                generation_id,
                index + 1,
                len(run.plan.agents),
                saved.get("name"),
            )
            return True
        except Exception as e:
            logger.error(
                "PROGRESSIVE [%s]: Agent '%s' failed: %s", generation_id, agent_name, e
            )
            await run.session.rollback()
            await _broadcast(
                generation_id,
                "entity_error",
                {
                    "type": "entity_error",
                    "index": index,
                    "entity_type": "agent",
                    "name": agent_name,
                    "error": str(e),
                },
            )
            return False

    async def _run_unassigned_phase(self, run: ProgressiveRun) -> None:
        """Tasks whose plan names no agent run after the agents."""
        for index, task_plan in run.unassigned_tasks:
            await self._run_planned_task(run, index, task_plan, fallback=False)

    async def _run_fallback_phase(self, run: ProgressiveRun) -> None:
        """Synthesize one task per planned task when generation produced none.

        Per-task LLM generation occasionally fails for EVERY task (small models
        returning malformed JSON). Reaching save or auto-execute with agents but
        zero tasks dies in crew preparation, so each planned task gets a minimal
        synthesized one, built from the plan name and the user's request.
        """
        if not run.task_results and run.plan.tasks and run.agent_results:
            logger.warning(
                "PROGRESSIVE [%s]: all task generation failed — synthesizing %d task(s) from the plan",
                run.generation_id,
                len(run.plan.tasks),
            )
            for index, task_plan in enumerate(run.plan.tasks):
                await self._run_planned_task(run, index, task_plan, fallback=True)

    async def _run_planned_task(
        self, run: ProgressiveRun, index: int, task_plan: PlanItem, *, fallback: bool
    ) -> None:
        """Run one plan task through the guard, then advance the task counter."""
        task_name = text_field(task_plan, "name", f"Task {run.global_task_index + 1}")
        await self._try_task(run, index, task_plan, task_name, fallback)
        run.global_task_index += 1

    async def _try_task(
        self,
        run: ProgressiveRun,
        index: int,
        task_plan: PlanItem,
        task_name: str,
        fallback: bool,
    ) -> None:
        """Save one task and announce it, or report it as an ``entity_error``.

        ``index`` is the task's position in the plan: the client maps the event
        onto that plan entry, so it must not be the generation order.
        """
        generation_id = run.generation_id
        try:
            if fallback:
                saved = await persist_fallback_task(run, task_plan, task_name)
                tool_ids: List[str] = []
            else:
                saved, tool_ids = await generate_planned_task(run, task_plan, task_name)
            run.task_results.append({**saved, "_plan": task_plan})
            await _broadcast(
                generation_id,
                "task_detail",
                {"type": "task_detail", "index": index, "task": saved},
            )
            if fallback:
                logger.info(
                    "PROGRESSIVE [%s]: Synthesized fallback task — %s",
                    generation_id,
                    saved.get("name"),
                )
            else:
                logger.info(
                    "PROGRESSIVE [%s]: Task %d/%d done — %s",
                    generation_id,
                    index + 1,
                    len(run.plan.tasks),
                    saved.get("name"),
                )
                await self._announce_genie_config(run, saved, tool_ids)
        except Exception as e:
            label = "Fallback task" if fallback else "Task"
            logger.error(
                "PROGRESSIVE [%s]: %s '%s' failed: %s",
                generation_id,
                label,
                task_name,
                e,
            )
            await run.session.rollback()
            await _broadcast(
                generation_id,
                "entity_error",
                {
                    "type": "entity_error",
                    "index": index,
                    "entity_type": "task",
                    "name": task_name,
                    "error": str(e),
                },
            )

    async def _announce_genie_config(
        self, run: ProgressiveRun, saved: Record, tool_ids: List[str]
    ) -> None:
        """A task holding the GenieTool needs a space chosen: suggest one."""
        if not any(run.tool_id_to_title.get(tid) == "GenieTool" for tid in tool_ids):
            return
        suggested = await self._suggest_genie_space(
            task_name=as_text(saved["name"]),
            task_description=as_text(saved.get("description", "")),
        )
        await _broadcast(
            run.generation_id,
            "tool_config_needed",
            {
                "type": "tool_config_needed",
                "task_id": saved["id"],
                "task_name": saved["name"],
                "tool_name": "GenieTool",
                "config_fields": ["spaceId"],
                "suggested_space": suggested,
            },
        )

    async def _finish_generation(
        self, ctx: GenerationContext, run: ProgressiveRun, root_span: object
    ) -> None:
        """Announce the results, record the recipe trial, auto-execute, and complete."""
        generation_id = ctx.generation_id
        for t in run.task_results:
            resolved = t.get("context", [])
            if resolved:
                await _broadcast(
                    generation_id,
                    "dependencies_resolved",
                    {
                        "type": "dependencies_resolved",
                        "task_id": t["id"],
                        "task_name": t.get("name", ""),
                        "context": resolved,
                    },
                )

        clean_tasks = [
            {k: v for k, v in t.items() if k != "_plan"} for t in run.task_results
        ]
        gen_complete_data: Dict[str, object] = {
            "type": "generation_complete",
            "status": "completed",
            "agents": run.agent_results,
            "tasks": clean_tasks,
        }

        # Measurement ledger: written with the ids that were actually persisted.
        await self._record_recipe_trial_isolated(
            ctx.recipe_decision, run.agent_results, clean_tasks, ctx.group_context
        )
        # Tell the user what this drew on, AFTER the fact. Reuse is surfaced, never
        # gated: an approval step on every generation would slow the common case.
        if ctx.recipe_decision is not None and ctx.recipe_decision.injected_labels:
            gen_complete_data["reused_recipes"] = ctx.recipe_decision.injected_labels

        gen_complete_data.update(
            await self._auto_execute_result(ctx, run.agent_results, clean_tasks)
        )
        await _broadcast(generation_id, "generation_complete", gen_complete_data)
        logger.info("PROGRESSIVE [%s]: Generation complete", generation_id)
        _set_trace_outputs(root_span, gen_complete_data)

    async def _auto_execute_result(
        self,
        ctx: GenerationContext,
        agent_results: List[Record],
        clean_tasks: List[Record],
    ) -> Dict[str, object]:
        """For ChatMode, launch the crew and report the execution id, or why not.

        The execution id is folded into ``generation_complete`` (a single terminal
        event) so the frontend can stop the stream at once. AgentBuilder leaves
        auto_execute False and only renders the plan as nodes.
        """
        if not getattr(ctx.request, "auto_execute", False):
            return {}
        generation_id = ctx.generation_id
        if not clean_tasks:
            # A crew with zero tasks cannot run: crew preparation needs one task.
            msg = (
                "Auto-execute skipped: the crew has no runnable tasks "
                "(task generation and the fallback both produced none)."
            )
            logger.error("PROGRESSIVE [%s]: %s", generation_id, msg)
            return {"execution_error": msg}
        try:
            from src.schemas.execution import CrewConfig
            from src.services.execution.service import ExecutionService

            crew_config = CrewConfig(
                **self.build_crew_config_from_generated(
                    ctx.request, agent_results, clean_tasks
                )
            )
            # session=None: the execution stack opens its own routed session, and
            # background_tasks=None launches via asyncio.create_task.
            exec_result = await ExecutionService(session=None).create_execution(
                config=crew_config,
                background_tasks=None,
                group_context=ctx.group_context,
            )
            logger.info(
                "PROGRESSIVE [%s]: Auto-execute launched execution %s",
                generation_id,
                exec_result.get("execution_id"),
            )
            return {
                "execution_id": exec_result.get("execution_id"),
                "run_name": exec_result.get("run_name"),
            }
        except Exception as exec_err:
            logger.error(
                "PROGRESSIVE [%s]: Auto-execute failed: %s", generation_id, exec_err
            )
            logger.error(traceback.format_exc())
            return {"execution_error": str(exec_err)}

    async def _generate_crew_plan(
        self,
        request: CrewStreamingRequest,
        group_context: Optional[GroupContext],
        model: str,
        plan_input: Optional[PlanInput] = None,
    ) -> Dict[str, Any]:
        """Fast LLM call to get crew outline (names/roles only).

        NOTE: This method is called from create_crew_progressive which runs as
        a background task after the request-scoped session is closed. It uses
        an independent session to log the LLM interaction.

        ``plan_input`` carries the caps (the upper bounds, plus any EXPLICIT count
        the user typed, which turns a bound into an exact target), the recipe
        exemplars, and the selected MCP metadata.
        """
        inputs = plan_input or PlanInput()
        # Dedicated lightweight plan template. The old approach sent the full
        # generate_crew template and told the model to IGNORE most of it.
        system_message = await TemplateService.get_effective_template_content(
            "generate_crew_plan", group_context
        )
        if not system_message:
            # Fallback for DBs seeded before the plan template existed.
            system_message = await TemplateService.get_effective_template_content(
                "generate_crew", group_context
            )
            if not system_message:
                raise KasalError(
                    "Required prompt template 'generate_crew_plan' not found"
                )
            system_message = PLAN_OUTLINE_PREFIX + system_message

        system_cap, cap_instruction = plan_constraints(inputs.caps)
        # Plan against what the USER actually asked, not the LLM rewrite the
        # dispatcher passes as ``prompt`` (which grows steps the user never named).
        typed = getattr(request, "original_prompt", None)
        planning_prompt = (
            typed if isinstance(typed, str) and typed.strip() else request.prompt
        )
        user_message = plan_user_message(
            planning_prompt, cap_instruction, inputs.mcp_capabilities
        )
        messages = plan_messages(
            system_cap + system_message + inputs.exemplars, user_message
        )

        # 4000 (was 2000): reasoning models spend part of the budget on hidden
        # reasoning tokens, so 2000 could exhaust before the plan JSON closed.
        content = await LLMManager.completion(
            messages=messages,
            model=model,
            temperature=0.3,
            max_tokens=4000,
            # The shape is REQUIRED of the model, not merely described to it.
            response_format=CrewPlan,
        )

        # Log via a ROUTED session: this runs in-process under asyncio.create_task,
        # where the raw factory is a snapshot only a subprocess ever swaps to
        # Lakebase, so the row would land in the wrong database.
        from src.db.session import routed_scoped_session

        try:
            async with routed_scoped_session() as log_session:
                log_service = LLMLogService(LLMLogRepository(log_session))
                await log_service.create_log(
                    endpoint="generate-crew-plan",
                    prompt=f"System: {system_message}\nUser: {user_message}",
                    response=content,
                    model=model,
                    status="success",
                    group_context=group_context,
                )
                await log_session.commit()
                logger.info("Logged generate-crew-plan interaction to database")
        except Exception as e:
            logger.error("Failed to log crew plan LLM interaction: %s", e)

        plan: Dict[str, Any] = robust_json_parser(content)

        # Malformed output (missing or wrongly typed lists) is an error, but a
        # VALID plan with zero agents is an answer: "there is nothing to build".
        if not isinstance(plan.get("agents"), list):
            raise BadRequestError("Plan returned no agents")

        if not isinstance(plan.get("tasks"), list):
            raise BadRequestError("Plan returned no tasks")

        return plan

    async def _suggest_genie_space(
        self, task_name: str, task_description: str
    ) -> Optional[Dict[str, object]]:
        """Query Genie spaces and suggest the best match based on task context."""
        try:
            from src.repositories.genie_repository import GenieRepository

            genie_repo = GenieRepository()

            # Search using task name as query
            response = await genie_repo.get_spaces(
                search_query=task_name,
                page_size=5,
                enabled_only=True,
            )
            if response.spaces:
                return _space_suggestion(response.spaces[0])

            # Fallback: first available space if the search returned nothing
            response = await genie_repo.get_spaces(page_size=1, enabled_only=True)
            if response.spaces:
                return _space_suggestion(response.spaces[0])

            return None
        except Exception as e:
            logger.warning("Failed to suggest Genie space: %s", e)
            return None

    async def _resolve_progressive_dependencies(
        self,
        task_results: List[Record],
        generation_id: str,
        repo: Optional[CrewGeneratorRepository] = None,
    ) -> None:
        """Resolve task context references (names) to database IDs."""
        effective_repo = repo or self.crew_generator_repository

        task_name_to_id: Dict[str, str] = {}
        for t in task_results:
            name = as_text(t.get("name"))
            tid = as_text(t.get("id"))
            if name and tid:
                task_name_to_id[name] = tid

        for t in task_results:
            context_refs = str_list(_plan_of(t), "context")
            if not context_refs:
                continue

            resolved_ids: List[str] = []
            for ref in context_refs:
                dep_id = task_name_to_id.get(ref)
                if dep_id and dep_id != t.get("id"):
                    resolved_ids.append(dep_id)

            if resolved_ids:
                try:
                    await effective_repo.update_task_dependencies(
                        as_text(t["id"]), resolved_ids
                    )
                    t["context"] = resolved_ids
                    logger.info(
                        "PROGRESSIVE [%s]: Task '%s' dependencies: %s",
                        generation_id,
                        t.get("name"),
                        resolved_ids,
                    )
                except Exception as e:
                    logger.error(
                        "PROGRESSIVE [%s]: Failed to set deps for '%s': %s",
                        generation_id,
                        t.get("name"),
                        e,
                    )


def _plan_of(task_result: Record) -> Dict[str, object]:
    """The plan entry a saved task was generated from (empty when absent)."""
    plan = task_result.get("_plan")
    return plan if isinstance(plan, dict) else {}


def _space_suggestion(space: GenieSpace) -> Dict[str, object]:
    """The fields of a Genie space the frontend needs to suggest it."""
    return {
        "id": space.id,
        "name": space.name,
        "description": space.description or "",
    }
