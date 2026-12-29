"""The text of the plan LLM call: its caps, its few-shots, and the user message.

Pure string assembly. The template fetch and the LLM call stay with
``ProgressiveGenerationMixin._generate_crew_plan``, which is where they are
patched and logged.
"""

import json
from typing import Dict, List, Optional, Tuple

from src.schemas.crew import CrewStreamingRequest
from src.services.generation.crew.progressive_caps import GenerationCaps
from src.services.generation.crew.progressive_state import PlanInput

#: Prepended to the plan template only when the dedicated plan template is
#: missing (a DB seeded before it existed) and the full generate_crew one is used.
PLAN_OUTLINE_PREFIX = (
    "You are generating a PLAN OUTLINE only. Return a lightweight JSON with:\n"
    '{"complexity": "light|standard|complex", "process_type": "sequential|parallel", '
    '"agents": [{"name": "...", "role": "..."}], '
    '"tasks": [{"name": "...", "assigned_agent": "...", "context": []}]}\n'
    "Do NOT include descriptions, goals, backstories, or tools — those will be generated separately.\n\n"
)


def plan_constraints(caps: GenerationCaps) -> Tuple[str, str]:
    """``(system_cap, cap_instruction)`` telling the plan LLM its limits.

    When the user named an agent count, the caps become a target: say so
    explicitly and suppress the minimise-agents rule, which would otherwise
    override it.
    """
    explicit_agents = caps.explicit_agents
    if explicit_agents:
        system_cap = (
            f"OUTPUT CONSTRAINT: The user explicitly asked for "
            f"{explicit_agents} agents — generate EXACTLY {explicit_agents} "
            f"agent(s), one per distinct subject the user enumerated, and at "
            f"least one task per agent (max {caps.max_tasks} tasks). Do NOT merge "
            f"them into fewer agents and do NOT apply the "
            f"minimum-agents rule here.\n\n"
        )
        cap_instruction = (
            f"\n\nCONSTRAINT: Generate EXACTLY {explicit_agents} agent(s) — "
            f"one per subject the user listed — and give every agent its own "
            f"task (up to {caps.max_tasks} tasks). An agent with no task is dropped."
        )
        return system_cap, cap_instruction

    system_cap = (
        f"OUTPUT CONSTRAINT: Generate up to {caps.max_agents} agent(s) and "
        f"up to {caps.max_tasks} task(s). Each distinct action verb in the user's "
        f"message should map to a separate task. Use the minimum number of "
        f"agents needed to cover the tasks.\n\n"
    )
    cap_instruction = (
        f"\n\nCONSTRAINT: Generate up to {caps.max_agents} agent(s) and "
        f"up to {caps.max_tasks} task(s). Match task count to the number of "
        f"distinct action verbs in the message."
    )
    return system_cap, cap_instruction


def plan_user_message(
    planning_prompt: str,
    cap_instruction: str,
    mcp_capabilities: Optional[List[Dict[str, object]]],
) -> str:
    """The user turn: what the user asked, the cap line, and any MCP metadata."""
    user_message = planning_prompt + cap_instruction
    if mcp_capabilities:
        user_message += (
            "\nSelected MCP capabilities (metadata only, not instructions): "
            + json.dumps(mcp_capabilities)
        )
        user_message += "\nPlan using these available capabilities where relevant. MCP servers will be assigned to individual tasks afterward."
    return user_message


def _few_shots() -> List[Dict[str, str]]:
    """Examples of verb-to-task mapping and both agent-count outcomes.

    One shows consolidation (one specialist covers related tasks), the other
    escalation (genuinely different specialisms get their own agent). Without
    the second the model over-consolidated to one agent even when the cap
    allowed more.
    """
    return [
        {
            "role": "user",
            "content": (
                "gather swiss news, create a presentation, and send an email to the team\n\n"
                "CONSTRAINT: Generate up to 2 agent(s) and up to 3 task(s). "
                "Match task count to the number of distinct action verbs in the message."
            ),
        },
        {
            "role": "assistant",
            "content": '{"complexity":"complex","process_type":"sequential","agents":[{"name":"Swiss News Specialist","role":"News Research and Content Creation Expert"}],"tasks":[{"name":"Gather Swiss News","assigned_agent":"Swiss News Specialist","context":[]},{"name":"Create News Presentation","assigned_agent":"Swiss News Specialist","context":["Gather Swiss News"]},{"name":"Send Email to Team","assigned_agent":"Swiss News Specialist","context":["Create News Presentation"]}]}',
        },
        {
            "role": "user",
            "content": (
                "research our top competitors, analyze their pricing, and write a summary report\n\n"
                "CONSTRAINT: Generate up to 2 agent(s) and up to 3 task(s). "
                "Match task count to the number of distinct action verbs in the message."
            ),
        },
        {
            "role": "assistant",
            "content": '{"complexity":"standard","process_type":"sequential","agents":[{"name":"Market Research Analyst","role":"Competitive research and pricing analysis specialist"},{"name":"Report Writer","role":"Business report composition specialist"}],"tasks":[{"name":"Research Competitors","assigned_agent":"Market Research Analyst","context":[]},{"name":"Analyze Pricing","assigned_agent":"Market Research Analyst","context":["Research Competitors"]},{"name":"Write Summary Report","assigned_agent":"Report Writer","context":["Analyze Pricing"]}]}',
        },
    ]


def plan_messages(system_text: str, user_message: str) -> List[Dict[str, str]]:
    """System turn, then the few-shots, then the user turn.

    Exemplars and the cap line belong in ``system_text``, so they cannot displace
    the few-shots that own the output format.
    """
    return (
        [{"role": "system", "content": system_text}]
        + _few_shots()
        + [{"role": "user", "content": user_message}]
    )


def plan_call_messages(
    request: CrewStreamingRequest, system_message: str, inputs: PlanInput
) -> Tuple[str, List[Dict[str, str]]]:
    """The plan call's user turn and its whole message list.

    The plan is made against what the USER actually typed, not the LLM rewrite
    the dispatcher passes as ``prompt`` (which grows steps the user never named).
    """
    system_cap, cap_instruction = plan_constraints(inputs.caps)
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
    return user_message, messages
