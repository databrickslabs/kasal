"""Routes for the intents that build something: an agent, a task or a crew."""

from src.schemas.dispatcher import IntentType
from src.schemas.task_generation import TaskGenerationRequest

from .route_context import RouteContext

GENERATION_INTENTS = frozenset(
    {
        IntentType.GENERATE_AGENT,
        IntentType.GENERATE_TASK,
        IntentType.GENERATE_CREW,
    }
)


async def run_generation_intent(ctx: RouteContext) -> object:
    """Run the generator for a GENERATE_* intent and return its result as-is."""
    prompt = ctx.suggested_prompt or ctx.request.message
    if ctx.intent == IntentType.GENERATE_AGENT:
        return await ctx.agent_service.generate_agent(
            prompt_text=prompt,
            model=ctx.request.model,
            tools=ctx.effective_tools,
            group_context=ctx.group_context,
            fast_planning=True,
        )
    if ctx.intent == IntentType.GENERATE_TASK:
        task_request = TaskGenerationRequest(
            text=prompt,
            model=ctx.request.model,
        )
        return await ctx.task_service.generate_and_save_task(
            task_request, ctx.group_context, fast_planning=True
        )
    # Crew generation runs progressively; the dispatch helper owns that flow.
    from src.services.generation.crew.dispatch import dispatch_progressive

    return await dispatch_progressive(
        ctx.crew_service,
        ctx.request,
        ctx.suggested_prompt,
        ctx.effective_tools,
        ctx.group_context,
        ctx.mlflow_enabled,
    )
