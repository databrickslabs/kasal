"""What one chat turn remembers.

Split out of ``chat/service.py`` (over the file-size limit) as one seam: the
unified ``Memory`` built for the turn before kickoff (chat-mode parity with
crews), and what runs fire-and-forget after the answer — the turn persisted,
sleep-time maintenance, and the session summary that keeps the next turn's
preamble bounded.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Dict, Optional

from src.services.chat.turn_setup import ChatTurn

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")


def _memory_config(turn: ChatTurn) -> Dict[str, object]:
    """Config the memory services read: group is the tenant boundary;
    session_id + memory_workspace_scope drive recall scope; agents/tasks
    feed the deterministic crew-id hash + the embedder's agent scan."""
    workspace_scope = getattr(turn.config, "memory_workspace_scope", None)
    return {
        "group_id": turn.group_id,
        "session_id": getattr(turn.config, "session_id", None),
        "memory_workspace_scope": (
            True if workspace_scope is None else bool(workspace_scope)
        ),
        "model": getattr(turn.config, "model", None),
        "name": "chat",
        "execution_id": turn.execution_id,
        "job_id": turn.execution_id,
        "agents": [turn.agent_spec],
        "tasks": [{"description": turn.prompt}],
    }


def _memory_scope(mem_config: Dict[str, object]) -> str:
    if mem_config["session_id"] and not mem_config["memory_workspace_scope"]:
        return "session"
    return "workspace"


async def build_turn_memory(agent: object, turn: ChatTurn) -> object:
    """Build this run's unified ``Memory`` and return it, or ``None``.

    Composes the EXISTING public ``CrewMemoryService`` building blocks (same
    backend selection, embedder, group/session scoping and crew-id rules the
    crew path uses) — it does NOT modify the crew path. Raises on a failure;
    the caller treats that as "no memory".
    """
    from src.schemas.memory_backend import MemoryBackendConfig
    from src.services.execution.config.crew_config_builder import CrewConfigBuilder
    from src.services.execution.config.embedder_config_builder import (
        EmbedderConfigBuilder,
    )
    from src.services.memory.run.crew_memory import CrewMemoryService

    user_token = getattr(turn.group_context, "access_token", None)
    mem_config = _memory_config(turn)
    memory_service = CrewMemoryService(mem_config, user_token)
    config_builder = CrewConfigBuilder(mem_config)

    # crew_kwargs-shaped dict so the existing helpers operate on our agent.
    crew_kwargs: Dict[str, object] = {"agents": [agent], "memory": True}

    # Embedder (Databricks/Lakebase need a custom one; default → None).
    embedder_builder = EmbedderConfigBuilder(mem_config, user_token)
    (
        crew_kwargs,
        custom_embedder,
        _embedder_config,
    ) = await embedder_builder.configure_embedder(crew_kwargs)

    # Backend config from DB → default (local SQLite) fallback.
    memory_backend_config = await memory_service.fetch_memory_backend_config()
    if not memory_backend_config:
        memory_backend_config = {"backend_type": "default"}

    crew_id = memory_service.generate_crew_id()
    memory_service.setup_storage_directory(crew_id, memory_backend_config)

    # "Disabled Configuration" → all memory types off → no memory.
    if config_builder.check_memory_disabled_by_backend_config(memory_backend_config):
        turn.log("Memory backend is the 'Disabled Configuration' — no memory")
        return None

    backend_type = memory_backend_config.get("backend_type")
    embedder_for_backend = (
        custom_embedder
        if backend_type in ("databricks", "lakebase")
        else crew_kwargs.get("embedder")
    )
    unified_storage = await memory_service.create_unified_storage(
        memory_backend_config, crew_id, embedder_for_backend
    )
    memory_config = MemoryBackendConfig(**memory_backend_config)
    memory_llm_override = await memory_service.resolve_memory_llm_override(
        memory_config
    )

    # Builds crew_kwargs['memory'] = Memory(...) AND sets agent.memory via
    # _attach_crew_memory_to_agents (it iterates crew_kwargs['agents']).
    memory_service.configure_crew_memory_components(
        crew_kwargs,
        memory_config,
        unified_storage,
        crew_id,
        custom_embedder,
        memory_llm_override=memory_llm_override,
    )

    # The Memory the components step actually built — the crew_kwargs
    # entry, not the agent attribute it failed to assign.
    attached = crew_kwargs.get("memory")
    if attached not in (None, True, False):
        turn.log(
            f"Memory enabled ({backend_type}, {_memory_scope(mem_config)} scope) "
            "— recall + persist"
        )
        return attached
    # Report the reason the memory layer RECORDED, not a guess.
    # "no backend/embedder" named two possible causes and identified
    # neither, and this module's logger.warning reaches no log file
    # from the in-process chat path — so a run that silently lost
    # memory left nothing to diagnose with. The execution log does
    # reach the Logs tab, so the real reason goes there.
    reason = (
        getattr(memory_service, "last_memory_error", None)
        or "storage or embedder unavailable (no reason recorded)"
    )
    turn.log(f"Memory unavailable for this run — {reason}")
    return None


def _remember_turn(turn: ChatTurn, agent_memory: object, answer: str) -> None:
    """Memory persist — fire-and-forget (never blocks the answer).
    The engine Agent does not auto-save; store the compact turn."""
    from src.services.memory.run.persist import format_turn_for_memory, remember_async

    remember_async(
        agent_memory,
        format_turn_for_memory(turn.prompt, answer, agent_memory),
        source="chat",
        agent_role=turn.role,
        metadata={"execution_id": turn.execution_id},
    )


def _schedule_maintenance(agent_memory: object) -> None:
    """Sleep-time maintenance — fire-and-forget, and throttled to at most one
    pass per scope per maintenance interval (Engines settings).

    The crew path runs this at teardown; chat never did, so a workspace that only
    used chat accumulated duplicate records forever and they crowded the
    6-snippet recall budget. A turn is far too frequent to maintain on every one,
    hence the throttle.
    """
    try:
        from src.services.memory.maintenance.passes import (
            schedule_maintenance_after_writes,
        )

        schedule_maintenance_after_writes(agent_memory)
    except Exception as maint_err:  # noqa: BLE001
        logger.debug("[light_agent] memory maintenance skipped: %s", maint_err)


def _compaction_groups(turn: ChatTurn) -> list[str]:
    groups = list(getattr(turn.group_context, "group_ids", None) or [])
    if not groups and turn.group_id and turn.group_id != "default":
        groups = [turn.group_id]
    return groups


def _compact_session(turn: ChatTurn, agent: object, budget_exhausted: bool) -> None:
    """Context compaction — fire-and-forget.

    When the session's un-summarized history is long enough, fold old turns into
    the running per-session summary so the next turn's preamble stays bounded.
    Kill-switch: CHAT_COMPACTION=false.
    """
    try:
        from src.services.chat.context_compaction import (
            compaction_enabled,
            maintain_session_summary,
        )

        _session_id = getattr(turn.config, "session_id", None)
        _compact_groups = _compaction_groups(turn)
        if (
            not budget_exhausted
            and compaction_enabled()
            and _session_id
            and _compact_groups
        ):
            _model_name = getattr(getattr(agent, "llm", None), "model", None)
            asyncio.create_task(
                maintain_session_summary(_session_id, _compact_groups, _model_name)
            )
    except Exception as compact_err:  # noqa: BLE001
        logger.debug("[light_agent] compaction skipped: %s", compact_err)


def follow_up_turn(
    turn: ChatTurn,
    agent: object,
    agent_memory: Optional[object],
    answer: str,
    budget_exhausted: bool,
) -> None:
    """What runs after the answer, none of it blocking the terminal status."""
    if not budget_exhausted and agent_memory is not None and (answer or "").strip():
        _remember_turn(turn, agent_memory, answer)
    if not budget_exhausted and agent_memory is not None:
        _schedule_maintenance(agent_memory)
    _compact_session(turn, agent, budget_exhausted)
