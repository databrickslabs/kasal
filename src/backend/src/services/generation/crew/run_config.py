"""The executable run config ChatMode auto-execute builds from a generated plan.

Backend mirror of the frontend ``buildCrewConfigFromGenerated``: agents keyed
``agent_<id>``, tasks ``task_<id>``, the chat turn's selections (MCP servers,
attached files and images, skills, Agent Bricks endpoints) injected into every
agent and task, task descriptions grounded with the user's request, task→agent
and task→task (context) links resolved, and the answer mode applied.

Used only for ChatMode auto-execute (``request.auto_execute``); the AgentBuilder
/ crew canvas never calls it — it renders the plan as nodes instead. Callers go
through ``CrewGenerationService.build_crew_config_from_generated``.

The generated agents and tasks are model output, so their values are read as
``object`` and narrowed where they are used.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, List, Optional

from src.core.llm.effort import EffortSettings
from src.services.generation.crew.answer_mode import apply_answer_mode

if TYPE_CHECKING:  # imported for the annotation only, no runtime cost
    from src.schemas.crew import CrewStreamingRequest

Spec = Dict[str, object]

#: The brief a restate/reshape turn gets instead of the research grounding.
#: ``services.memory.text`` strips it from what memory keeps of the task.
ANSWER_FROM_CONVERSATION_RULE = (
    "Restate or reshape that answer as asked. Use a tool only for something the "
    "transcript does not contain; do not research the question again."
)

AGENTBRICKS_TOOL_ID = "71"  # AgentBricksTool seed id

OPTIONAL_AGENT_FIELDS = (
    "llm",
    "function_calling_llm",
    "max_iter",
    "max_rpm",
    "max_execution_time",
    "memory",
    "verbose",
    "allow_delegation",
    "cache",
    "system_template",
    "prompt_template",
    "response_template",
    "allow_code_execution",
    "code_execution_mode",
    "max_retry_limit",
    "use_system_prompt",
    "respect_context_window",
    # Agent-level skills survive the copy like any other generated field;
    # a chat-turn pick then UNIONS into them below.
    "skills",
)

# ── ChatMode answer mode → reasoning budget / execution_type ──────────────────
# The mode selects the MODEL's native reasoning budget (thinking effort) rather
# than a prompted planner — the engine has no planner/replan loop, so the old
# `planning` / `planning_llm` flags were a silent no-op and are gone.
# chat     = single light agent (Agent.kickoff_async), no crew, no extra thinking
# research = crew with a medium reasoning budget
# deep     = crew with a high reasoning budget
# The effort rides in inputs.reasoning_config and is applied per agent to the
# agent's own LLM by the shared agent builder, capability-gated per model
# (unsupported models drop it silently — see utils/model_config).
_REASONING_EFFORT = {"research": "medium", "deep": "high"}


def _items(value: object, *, unpacking: bool = False) -> Iterable[object]:
    """``value or []`` — a generated list that may be missing or malformed.

    A non-iterable raises the TypeError Python raises for ``for`` (or, with
    ``unpacking``, for ``[*value]``), as the builder always has.
    """
    if not value:
        return ()
    if isinstance(value, Iterable):
        return value
    kind = type(value).__name__
    if unpacking:
        raise TypeError(f"Value after * must be an iterable, not {kind}")
    raise TypeError(f"'{kind}' object is not iterable")


def _is_agentbricks_tool(tool: object) -> bool:
    return str(tool) == AGENTBRICKS_TOOL_ID or str(tool) == "AgentBricksTool"


def _tool_configs(spec: Spec) -> Dict[str, object]:
    """``spec["tool_configs"]``, created the first time a selection needs it."""
    configs = spec.get("tool_configs")
    if not isinstance(configs, dict):
        configs = {}
        spec["tool_configs"] = configs
    return configs


@dataclass(frozen=True)
class _ChatTurn:
    """What this chat turn brings to every generated agent and task."""

    mcp_servers: List[str]
    # Files attached in this chat turn. When present, the knowledge search tool
    # is scoped to ONLY these files (by basename), so the run grounds on the
    # just-uploaded document instead of any other file in the group.
    knowledge_file_paths: List[str]
    # Images attached in this chat turn — stamped on every agent as plain
    # dicts so the prompt hint can name them (see chat/attachment_hint).
    image_assets: List[Dict[str, object]]
    # Skills picked in the chat "+" menu — attached to EVERY agent (skills are
    # agent-level; the kernel builder reads spec["skills"] and injects the
    # <available_skills> block + load_skill/read_skill_file tools). Mirrors the
    # MCP/Agent-Bricks injection: a chat-turn selection, not an LLM choice.
    requested_skills: List[str]
    user_request: Optional[str]
    # Agent Bricks endpoints picked in the chat "+" menu. This builder is the
    # ONLY config path for ChatMode auto-execute (the Crew canvas / AgentBuilder
    # build their run config from saved-node tool_configs instead, which already
    # carry the endpoint — that's why those channels work and chat didn't).
    agentbricks_endpoints: List[str]
    # A turn the dispatcher judged a restatement of the answer on screen gets a
    # different brief: the transcript is the source, tools are for gaps only.
    answer_from_conversation: bool

    @classmethod
    def from_request(cls, request: "CrewStreamingRequest") -> "_ChatTurn":
        raw_images = getattr(request, "image_assets", None)
        return cls(
            mcp_servers=list(request.mcp_servers or []),
            knowledge_file_paths=list(
                getattr(request, "knowledge_file_paths", None) or []
            ),
            image_assets=[
                a.model_dump() if hasattr(a, "model_dump") else dict(a)
                for a in (raw_images if isinstance(raw_images, (list, tuple)) else [])
            ],
            requested_skills=list(getattr(request, "skills", None) or []),
            user_request=request.original_prompt or request.prompt,
            agentbricks_endpoints=list(
                getattr(request, "agentbricks_endpoints", None) or []
            ),
            answer_from_conversation=bool(
                getattr(request, "answer_from_conversation", False)
            ),
        )

    def equip_agentbricks(self, tools: object) -> object:
        """Equip the AgentBricksTool when an endpoint is picked; strip it otherwise.

        With NO endpoint picked, any AgentBricksTool the generator/LLM equipped
        on its own goes: unconfigured, it aborts the task ("endpoint name is not
        configured"). Only real lists are touched — any other value (None, or a
        loose test mock) is returned as is, so a non-list is never iterated.
        """
        if not isinstance(tools, list):
            return tools
        if not self.agentbricks_endpoints:
            return [t for t in tools if not _is_agentbricks_tool(t)]
        if any(_is_agentbricks_tool(t) for t in tools):
            return tools
        return [*tools, AGENTBRICKS_TOOL_ID]

    def attach_to_agent(self, cfg: Spec) -> None:
        self._attach_mcp(cfg)
        if self.requested_skills:
            # Union with any skills the generator already put on the agent
            # (copied with the optional fields), so a chat-turn pick adds to —
            # never replaces — a generated agent's skills.
            existing = _items(cfg.get("skills"), unpacking=True)
            merged = [*existing, *self.requested_skills]
            cfg["skills"] = list(dict.fromkeys(merged))
        self._attach_sources(cfg)

    def attach_to_task(self, entry: Spec) -> None:
        self._attach_mcp(entry)
        self._attach_sources(entry)

    def _attach_mcp(self, spec: Spec) -> None:
        if self.mcp_servers:
            _tool_configs(spec)["MCP_SERVERS"] = {"servers": self.mcp_servers}

    def _attach_sources(self, spec: Spec) -> None:
        """Attached files, images and the Agent Bricks endpoint, in that order."""
        if self.knowledge_file_paths:
            _tool_configs(spec)["DatabricksKnowledgeSearchTool"] = {
                "file_paths": self.knowledge_file_paths
            }
        if self.image_assets:
            spec["image_assets"] = list(self.image_assets)
        if self.agentbricks_endpoints:
            _tool_configs(spec)["AgentBricksTool"] = {
                "endpointName": self.agentbricks_endpoints
            }

    def grounded(self, base_desc: str) -> str:
        """The task description plus the turn's brief.

        Generated task descriptions are often generic mission statements; the
        chat prompt and attached MCP sources give the crew a concrete question,
        so it actually queries its tools. A restatement turn gets the transcript
        brief instead: with "this run exists to answer it" plus "query the MCP
        sources", the agent researched a report it could already see in full.
        """
        grounding: List[str] = []
        if self.user_request and self.answer_from_conversation:
            grounding.append(
                "ANSWER FROM THE CONVERSATION — the transcript above already "
                f"holds what this turn needs:\n{self.user_request}"
            )
            grounding.append(ANSWER_FROM_CONVERSATION_RULE)
        elif self.user_request:
            grounding.append(
                f"USER REQUEST — this run exists to answer it:\n{self.user_request}"
            )
        if self.mcp_servers and not self.answer_from_conversation:
            grounding.append(
                f"MCP data sources attached — query them for data questions: {', '.join(self.mcp_servers)}"
            )
        if self.agentbricks_endpoints:
            grounding.append(
                "An Agent Bricks agent is assigned to this task — use the AgentBricksTool to "
                "delegate the request to it and base your answer on its response: "
                f"{', '.join(self.agentbricks_endpoints)}"
            )
        return f"{base_desc}\n\n" + "\n\n".join(grounding) if grounding else base_desc


def _agent_spec(
    agent: Mapping[str, object], request: "CrewStreamingRequest", turn: _ChatTurn
) -> Spec:
    cfg: Spec = {
        "role": agent.get("role") or "",
        "goal": agent.get("goal") or "",
        "backstory": agent.get("backstory") or "",
        "tools": turn.equip_agentbricks(agent.get("tools") or []),
    }
    for field in OPTIONAL_AGENT_FIELDS:
        if agent.get(field) is not None:
            cfg[field] = agent[field]
    # Honor the model picker: when an agent carries no explicit model, use the
    # request's selected model. Without this the chat (light-agent) fast path —
    # whose default agent has no llm — silently falls back to the engine default
    # (databricks-llama-4-maverick), which serializes MCP/Genie tool calls as
    # Pythonic text instead of executing them (no tool runs, no tool trace). The
    # picker model (e.g. claude-sonnet) tool-calls reliably.
    if request.model and not cfg.get("llm"):
        cfg["llm"] = request.model
    turn.attach_to_agent(cfg)
    # "No memory" mode: force every agent to be created without memory so the
    # backend disables crew memory entirely (nothing recalled/persisted).
    if request.disable_memory:
        cfg["memory"] = False
    return cfg


def _task_context(deps: object) -> List[str]:
    """``task_<id>`` keys of the tasks this one depends on (ids or ``{"id": …}``)."""
    context: List[str] = []
    for dep in _items(deps):
        if isinstance(dep, str):
            context.append(f"task_{dep}")
        elif isinstance(dep, dict) and dep.get("id"):
            context.append(f"task_{dep['id']}")
    return context


def _task_spec(
    task: Mapping[str, object], tid: str, agent_key: Optional[str], turn: _ChatTurn
) -> Spec:
    context = _task_context(task.get("context"))
    description = turn.grounded(str(task.get("description") or ""))
    entry: Spec = {
        "id": tid,
        "description": description,
        "expected_output": task.get("expected_output") or "",
        "tools": turn.equip_agentbricks(task.get("tools") or []),
        "context": context,
        "agent": agent_key,
        "async_execution": bool(task.get("async_execution")),
        "output_file": task.get("output_file") or f"output/{tid}.md",
    }
    turn.attach_to_task(entry)
    return entry


def _run_inputs(
    request: "CrewStreamingRequest", reasoning_effort: Optional[str]
) -> Dict[str, object]:
    """What rides in ``inputs`` — prepare_and_run_crew reads it from there."""
    inputs: Dict[str, object] = {}
    if reasoning_effort:
        inputs["reasoning_config"] = {"reasoning_effort": reasoning_effort}
    execution_effort = getattr(request, "execution_effort", None)
    if isinstance(execution_effort, EffortSettings):
        inputs["execution_effort"] = execution_effort.model_dump(exclude_none=True)
    if getattr(request, "user_message_id", None):
        inputs["chat_user_message_id"] = request.user_message_id
    return inputs


def build_run_config(
    request: "CrewStreamingRequest",
    agent_results: Sequence[Mapping[str, object]],
    clean_tasks: Sequence[Dict[str, object]],
) -> Spec:
    """Build an executable crew config (CrewConfig dict); see the module docstring."""
    turn = _ChatTurn.from_request(request)

    agents_yaml: Dict[str, Spec] = {}
    agent_id_to_key: Dict[str, str] = {}
    for agent in agent_results:
        aid = str(agent.get("id") or "")
        key = f"agent_{aid}"
        agent_id_to_key[aid] = key
        agents_yaml[key] = _agent_spec(agent, request, turn)

    tasks_yaml: Dict[str, Spec] = {}
    # The generated task, keyed the same way as its entry, so the answer-mode
    # pass below can recover fields this builder does not copy across — the
    # per-task ``llm_guardrail`` above all.
    generated_by_key: Dict[str, Dict[str, object]] = {}
    for task in clean_tasks:
        tid = str(task.get("id") or "")
        key = f"task_{tid}"
        generated_by_key[key] = task
        agent_id = str(task.get("agent_id") or task.get("agent") or "")
        tasks_yaml[key] = _task_spec(task, tid, agent_id_to_key.get(agent_id), turn)

    mode = getattr(request, "chat_mode_type", "chat") or "chat"
    reasoning_effort = _REASONING_EFFORT.get(mode)

    # Everything else the mode implies — the per-task guardrail that was
    # generated and then dropped, execution caps, degrade-vs-abort, and (in
    # deep) the JSON envelope and its gate. Reasoning effort alone was the
    # ENTIRE difference between research and deep, and on a model without a
    # native reasoning budget that was no difference at all.
    apply_answer_mode(mode, agents_yaml, tasks_yaml, generated_by_key)

    return {
        "agents_yaml": agents_yaml,
        "tasks_yaml": tasks_yaml,
        "inputs": _run_inputs(request, reasoning_effort),
        "reasoning": reasoning_effort is not None,
        "model": request.model or None,
        "execution_type": "agent" if mode == "chat" else "crew",
        # Read by the crew-config builder to resolve the run-level wall
        # clock from the same budget profile the agent caps came from.
        "chat_mode_type": mode,
        # NOTE: inert — accepted on ExecutionConfig, plumbed through four
        # call sites, read as a condition nowhere. Kept because it is a
        # public API field; retiring it is a breaking change of its own and
        # does not belong in this one. Do not mistake it for the real
        # schema work above (output_schema / gate).
        "schema_detection_enabled": True,
        "session_id": request.session_id,
        "memory_workspace_scope": request.memory_workspace_scope,
    }
