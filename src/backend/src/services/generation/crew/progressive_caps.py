"""How many agents and tasks one streamed generation may plan.

Caps are UPPER BOUNDS handed to the plan LLM, not predictions: the plan decides
the actual counts by mapping the user's distinct actions to tasks (the
``generate_crew_plan`` template and its few-shots own that). NEVER derive
ceilings from keyword heuristics here: a hardcoded verb lexicon once capped
"list data products, understand the contracts, ..." to ONE task because none of
its verbs were in the list. Only an EXPLICIT numeric request ("4 agents",
"8 tasks", spelled out or digits) tightens or raises the caps.
"""

import logging
import re
from dataclasses import dataclass
from typing import Optional

from src.schemas.crew import CrewStreamingRequest

logger = logging.getLogger(__name__)

ABSOLUTE_MAX_AGENTS = 10
ABSOLUTE_MAX_TASKS = 10
# Defaults mirror the generate_crew template LIMITS ("at most 3 agents and 6
# tasks unless the user explicitly asks for more").
DEFAULT_MAX_TASKS = 6
DEFAULT_MAX_AGENTS = 3

#: Spelled-out counts matter as much as digits: the dispatcher's prompt rewrite
#: turns "create 4 agents" into "four specialized agents".
NUMBER_WORDS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
}

_NUMBER_TOKEN = r"\d+|" + "|".join(NUMBER_WORDS)


@dataclass(frozen=True)
class GenerationCaps:
    """The agent and task ceilings a plan must stay within.

    ``requested_*`` is set only when the user named a count explicitly; it turns
    the cap from an upper bound into an exact target in the plan prompt.
    """

    max_agents: int = 1
    max_tasks: int = 1
    requested_agents: Optional[int] = None
    requested_tasks: Optional[int] = None

    @property
    def explicit_agents(self) -> Optional[int]:
        """The agent count the user asked for in words, else None."""
        return self.max_agents if self.requested_agents is not None else None


def is_chat_answer_run(request: CrewStreamingRequest) -> bool:
    """True only for the ChatMode ANSWER run (``chat`` AND ``auto_execute``).

    Never gate generation on ``chat_mode_type`` alone: the field defaults to
    ``"chat"``, and the AgentBuilder canvas chat sends ``auto_execute=False``
    with that default and must still plan a full crew.
    """
    return (getattr(request, "chat_mode_type", "chat") or "chat") == "chat" and getattr(
        request, "auto_execute", False
    )


def _count_pattern(noun: str) -> str:
    # A bounded gap (<= 3 words, e.g. "4 specialized research agents") and a
    # lookahead so a count cannot be claimed ACROSS the other noun: "4 agents
    # and 8 tasks" must read tasks=8, not greedily tasks=4.
    return r"\b(%s)\s+(?:(?!agents?\b|tasks?\b)\w+\s+){0,3}%s\b" % (
        _NUMBER_TOKEN,
        noun,
    )


def parse_requested_count(combined_prompt: str, noun: str) -> Optional[int]:
    """The number the user put before ``noun`` ("tasks?" / "agents?"), if any."""
    match = re.search(_count_pattern(noun), combined_prompt)
    if not match:
        return None
    token = match.group(1)
    return int(token) if token.isdigit() else NUMBER_WORDS[token]


def compute_caps(request: CrewStreamingRequest, generation_id: str) -> GenerationCaps:
    """Derive the plan ceilings from the request, before the plan LLM runs.

    Checks BOTH the (possibly LLM-rewritten) prompt AND the original user message
    for explicit count requests.
    """
    user_prompt = (request.prompt or "").lower()
    original_prompt = (getattr(request, "original_prompt", None) or "").lower()
    combined = user_prompt + " " + original_prompt

    requested_tasks = parse_requested_count(combined, "tasks?")
    requested_agents = parse_requested_count(combined, "agents?")

    if requested_tasks is not None:
        max_tasks = min(requested_tasks, ABSOLUTE_MAX_TASKS)
        logger.info(
            "PROGRESSIVE [%s]: User requested %d tasks", generation_id, max_tasks
        )
    else:
        max_tasks = DEFAULT_MAX_TASKS

    if requested_agents is not None:
        max_agents = min(requested_agents, ABSOLUTE_MAX_AGENTS)
        logger.info(
            "PROGRESSIVE [%s]: User requested %d agents", generation_id, max_agents
        )
        # An explicit agent count can exceed the default task ceiling ("5 agents"
        # with no task count): every agent needs a task of its own or the orphan
        # sweep deletes it again.
        if requested_tasks is None and max_agents > max_tasks:
            max_tasks = min(max_agents, ABSOLUTE_MAX_TASKS)
    else:
        max_agents = min(DEFAULT_MAX_AGENTS, max_tasks)

    caps = GenerationCaps(
        max_agents=max_agents,
        max_tasks=max_tasks,
        requested_agents=requested_agents,
        requested_tasks=requested_tasks,
    )
    # Chat (light agent) ANSWER mode runs a SINGLE Agent.kickoff_async: force
    # exactly one agent and one task. This is a defensive guard; the answer run
    # normally short-circuits into the chat fast path before planning.
    if is_chat_answer_run(request):
        logger.info(
            "PROGRESSIVE [%s]: chat (light agent) answer mode — capping to 1 agent / 1 task",
            generation_id,
        )
        return GenerationCaps(
            max_agents=1,
            max_tasks=1,
            requested_agents=requested_agents,
            requested_tasks=requested_tasks,
        )
    return caps
