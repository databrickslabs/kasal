"""What a chat turn knows before its agent is built.

Split out of ``chat/service.py`` (over the file-size limit) as one seam: the
single agent and the prompt read off the run config, the workspace the turn runs
in, the deck palette, the trace labels and the conversation preamble. The
result is a :class:`ChatTurn`, which every later step of the run reads.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Protocol

from src.utils.user_context import GroupContext

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")

RunLog = Callable[[str], None]


class TurnService(Protocol):
    """The LightAgentService steps a turn is prepared with."""

    def _resolve_group_id(
        self, config: object, group_context: Optional[GroupContext]
    ) -> str: ...

    async def _conversation_preamble(
        self,
        config: object,
        group_context: Optional[GroupContext],
        group_id: str,
        log: RunLog,
    ) -> str: ...


@dataclass
class ChatTurn:
    """One chat turn: the run, its single agent, its prompt and its labels."""

    execution_id: str
    config: object
    group_context: Optional[GroupContext]
    log: RunLog
    agent_spec: Dict[str, object]
    prompt: str
    group_id: str
    slide_edit: bool
    role: str
    trace_context: str
    turn_key: str
    group_email: Optional[str]
    conversation_preamble: str


def run_log(execution_id: str, group_context: Optional[GroupContext]) -> RunLog:
    """The run's execution-log writer.

    Best-effort execution log line. The main-process logs writer drains the queue
    to the DB, surfacing these in the run's Logs tab. Thread-safe (plain queue) so
    it is also callable from the bus's handler threads; never raises.
    """
    from src.services.execution.logs.queue import enqueue_log

    def _log(msg: str) -> None:
        with contextlib.suppress(Exception):
            enqueue_log(
                execution_id=execution_id, content=msg, group_context=group_context
            )

    return _log


def restore_user_context(group_context: Optional[GroupContext]) -> None:
    """Detached background task: re-establish auth context (group + OBO token).

    build_agent_llm REQUIRES a group_id and OBO-protected Databricks models need
    the user token in UserContext, so this MUST run before the build.
    """
    from src.utils.user_context import UserContext

    if group_context:
        try:
            UserContext.set_group_context(group_context)
            if _obo_token := getattr(group_context, "access_token", None):
                UserContext.set_user_token(_obo_token)
        except Exception as ctx_err:  # noqa: BLE001
            logger.warning("[light_agent] Could not set user context: %s", ctx_err)


def _agent_spec(config: object) -> Dict[str, object]:
    """Resolve the single agent spec from the config."""
    agent_spec: Optional[Dict[str, object]] = None
    agents_yaml = getattr(config, "agents_yaml", None)
    if agents_yaml and isinstance(agents_yaml, dict):
        for agent_key, agent_config in agents_yaml.items():
            agent_spec = dict(agent_config)
            agent_spec.setdefault("id", agent_key)
            break
    elif (
        (agents := getattr(config, "agents", None))
        and isinstance(agents, list)
        and agents
    ):
        agent_spec = dict(agents[0])
    if not agent_spec:
        raise ValueError(
            "Light agent execution requires exactly one agent in the config"
        )
    return agent_spec


def _prompt(config: object) -> str:
    """Prompt = the (already user-grounded) first task description."""
    prompt = ""
    tasks_yaml = getattr(config, "tasks_yaml", None)
    if tasks_yaml and isinstance(tasks_yaml, dict):
        for _tid, task_config in tasks_yaml.items():
            prompt = str(task_config.get("description") or "")
            expected = str(task_config.get("expected_output") or "")
            if expected:
                prompt = f"{prompt}\n\nExpected output: {expected}"
            break
    elif (
        (tasks := getattr(config, "tasks", None)) and isinstance(tasks, list) and tasks
    ):
        prompt = str(tasks[0].get("description") or "")
    if not prompt.strip():
        _inputs = getattr(config, "inputs", None) or {}
        prompt = str(_inputs.get("user_request") or _inputs.get("prompt") or "")
    if not prompt.strip():
        raise ValueError("Light agent execution requires a prompt (task description)")
    return prompt


async def _deck_themes(prompt: str, group_id: str) -> Optional[Dict[str, object]]:
    """The WORKSPACE deck palette (Configuration -> UI), for a turn asking for a deck.

    ROUTED. Chat is the only path that runs IN-PROCESS, in a FastAPI
    BackgroundTask — so the request's session is already closed, and the helper
    used here before (request_scoped_session, since deleted) fell back to the raw
    async_session_factory, a per-process snapshot that ONLY a subprocess ever
    swaps to Lakebase. Every read a turn makes is tenant data that lives in
    Lakebase (agent tool_configs, API keys, chat history), so on the snapshot chat
    silently read local SQLite: an MCP server enabled for the workspace gave
    "Added 1 explicit MCP servers" in Agent Builder and "Added 0" here.
    """
    from src.db.session import routed_scoped_session
    from src.services.a2ui.compose import deck_intent, resolve_themes

    if not deck_intent(prompt):
        return None
    try:
        from src.services.settings.ui import UIConfigService

        async with routed_scoped_session() as _ui_session:
            _ui_cfg = await UIConfigService(
                _ui_session,
                group_id=(group_id if group_id != "default" else None),
            ).get_config()
        if getattr(_ui_cfg, "enabled", False):
            return resolve_themes({"style_json": getattr(_ui_cfg, "style_json", None)})
    except Exception as theme_err:  # noqa: BLE001 — defaults still render
        logger.debug("[light_agent] deck theme load skipped: %s", theme_err)
    return None


async def _ensure_logs_writer() -> None:
    """Make sure the main-process logs writer is draining the queue."""
    try:
        from src.services.execution.logs.writer_task import LogWriterTask

        await LogWriterTask.ensure_writer_started()
    except Exception as w_err:  # noqa: BLE001
        logger.debug("[light_agent] logs writer ensure skipped: %s", w_err)


def _log_group_resolution(
    group_id: str,
    config: object,
    group_context: Optional[GroupContext],
    group_email: Optional[str],
) -> None:
    """Diagnostic: MCP servers are workspace-scoped, so the resolved group_id must
    match the workspace where a server was enabled or MCP resolves to 0. Log every
    input so a mismatch (e.g. resolving to a domain/team group instead of the
    personal workspace) is visible in the run logs."""
    logger.info(
        "[light_agent] group resolution: resolved=%r config.group_id=%r "
        "primary_group_id=%r group_ids=%r group_email=%r",
        group_id,
        getattr(config, "group_id", None),
        getattr(group_context, "primary_group_id", None),
        getattr(group_context, "group_ids", None),
        group_email,
    )


async def prepare_turn(
    service: TurnService,
    execution_id: str,
    config: object,
    group_context: Optional[GroupContext],
    log: RunLog,
) -> ChatTurn:
    """Read the turn off the run config and announce it in the run's logs."""
    from src.services.chat.catalog_agent import fill_tool_configs_from_catalog
    from src.services.chat.diagram_directive import apply_diagram_directive

    agent_spec = _agent_spec(config)
    # The catalog agent of THIS workspace fills missing tool_configs; a
    # turn with no workspace is refused (see chat/catalog_agent.py).
    await fill_tool_configs_from_catalog(agent_spec, group_context)
    prompt = _prompt(config)
    group_id = service._resolve_group_id(config, group_context)

    # Teach the chat agent to render diagrams/decks as self-contained HTML
    # (see diagram_directive). The rich slide-design template is added only
    # for presentation/slide requests, so ordinary chat turns stay lean —
    # and it is colored by the WORKSPACE deck palette (Configuration -> UI),
    # loaded here only when the turn actually asks for a deck.
    slide_edit = getattr(config, "output_contract", None) == "slide"
    if not slide_edit:
        themes = await _deck_themes(prompt, group_id)
        apply_diagram_directive(agent_spec, prompt, themes=themes)
    group_email = getattr(group_context, "group_email", None)
    _log_group_resolution(group_id, config, group_context, group_email)
    role = str(agent_spec.get("role") or agent_spec.get("name") or "Assistant")
    # Short label for the trace's event_context (the user's ask, one line).
    trace_context = (prompt.strip().splitlines()[0] if prompt.strip() else "chat")[:120]
    # A stable identity for THIS question, stamped on every row this
    # turn writes. The replay cassette needs both sides to name the
    # same bucket before it can match a call by position, and nothing
    # else here can serve: event_context is the generated task's first
    # line, which is the same sentence for every chat turn ever run.
    # The full prompt is not — it carries the user's request verbatim.
    # Hashed rather than stored: the description runs to kilobytes and
    # would otherwise be repeated on every tool row.
    turn_key = hashlib.sha256(prompt.strip().encode()).hexdigest()[:16]

    # Prior turns of THIS chat session. Each light-agent turn runs as an
    # isolated kickoff with no built-in history, so without this the agent
    # cannot recall what was just said (e.g. the user's name). Prepended to
    # the kickoff prompt ONLY — trace + memory keep the clean current ask.
    from src.core.sse_manager import sse_manager as _sse

    _sse.register_job_owner(execution_id, group_id)  # audit F04
    conversation_preamble = await service._conversation_preamble(
        config, group_context, group_id, log
    )

    # Make sure the main-process logs writer is draining the queue, then log
    # the run start so the Logs tab is populated for this light run too.
    await _ensure_logs_writer()
    log(f"Chat agent '{role}' started")
    log(f"Prompt: {trace_context}")
    return ChatTurn(
        execution_id=execution_id,
        config=config,
        group_context=group_context,
        log=log,
        agent_spec=agent_spec,
        prompt=prompt,
        group_id=group_id,
        slide_edit=slide_edit,
        role=role,
        trace_context=trace_context,
        turn_key=turn_key,
        group_email=group_email,
        conversation_preamble=conversation_preamble,
    )
