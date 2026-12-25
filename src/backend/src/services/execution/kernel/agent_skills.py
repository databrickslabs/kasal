"""Attaching Agent Skills to a built agent — the kernel's single seam.

Both halves of the mechanism land here, together, because they are useless
apart: the TIER-1 block tells the model which skills exist, and the ``load_skill``
/ ``read_skill_file`` tools are how it reads one. A block with no tools is a list
the model cannot act on; tools with no block are tools it never thinks to call.

In the KERNEL rather than in a path, so chat, crew and flow all inherit it from
one edit — the same reason the security preamble lives beside this.

Opens its OWN database session. ``build_agent`` has no session, and more to the
point this runs inside the spawned crew interpreter too, where the caller's
session does not exist. An isolated session is the only thing that behaves the
same on both sides of that boundary.
"""

from typing import Any, Dict, Iterable, List, Optional

from src.core.logger import LoggerManager

#: The CREW logger, not ``logging.getLogger(__name__)``. The subprocess forwards
#: only LoggerManager's crew records to execution logs, so a module logger here
#: writes somewhere nobody reading a failed run will look — which is exactly how
#: "did my skill attach?" stayed unanswerable while the answer was being logged.
logger = LoggerManager.get_instance().crew


def skill_names_of(spec: Dict[str, Any]) -> List[str]:
    """The skills an agent spec asks for.

    Tolerates a list of names or a list of objects, because the frontend sends
    names and generation sends rows, and a helper that handled only one would
    fail on exactly the path with no test.
    """
    raw = spec.get("skills") or []
    if isinstance(raw, str):
        raw = [raw]
    names: List[str] = []
    for entry in raw:
        if isinstance(entry, str):
            names.append(entry)
        elif isinstance(entry, dict) and entry.get("name"):
            names.append(str(entry["name"]))
    return names


async def inject_skills(
    agent_kwargs: Dict[str, Any],
    spec: Dict[str, Any],
    *,
    group_id: Optional[str],
    label: str = "",
    tool_context: Optional[Dict[str, str]] = None,
) -> int:
    """Give this agent its skills. Returns how many were attached.

    Appends the ``<available_skills>`` block to whichever prompt field actually
    reaches the model — ``system_template`` when the agent has one, otherwise
    ``backstory``, which the default system prompt embeds. Same rule the security
    preamble follows, and for the same reason: a block written to a field the
    model never sees is indistinguishable from no skills at all.

    Skills tagged for a TOOL parameter (``kasal-tool-param``) are also fed into
    the agent's tools here; pass ``tool_context`` to receive that
    ``{param: text}`` so the caller can carry it to tools built later (a task's).

    Never raises. A database it cannot reach costs the agent its skills, not its
    run.
    """
    names = skill_names_of(spec)
    group_ids = [group_id] if group_id else []

    try:
        from src.db.session import get_isolated_db_session
        from src.services.skills.injection import build_prompt_section
        from src.services.skills.loader import resolve_for_agent

        async with get_isolated_db_session() as session:
            skills = await resolve_for_agent(names, group_ids, session)
            from src.services.decisions.policies import rank

            skills = await rank(
                "skill_recommendation",
                spec.get("goal") or label,
                skills,
                [{"name": s.name, "description": s.description} for s in skills],
                group_id=group_id,
            )
            section = build_prompt_section(skills)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[skills] not attached to agent '%s': %s", label, exc)
        return 0

    if not skills or not section:
        # Logged, because "is my skill actually being used?" was otherwise
        # unanswerable from the logs — silence looked identical whether the
        # agent had none attached or the attachment was dropped upstream.
        if names:
            logger.warning(
                "[skills] agent '%s' asked for %s but none resolved for group %s.",
                label,
                ", ".join(names),
                group_id,
            )
        else:
            logger.debug("[skills] agent '%s' has no skills attached.", label)
        return 0

    field = "system_template" if agent_kwargs.get("system_template") else "backstory"
    agent_kwargs[field] = (agent_kwargs.get(field) or "") + "\n\n" + section

    _add_skill_tools(agent_kwargs, group_ids)
    _feed_tool_params(agent_kwargs, skills, tool_context, label)

    logger.info(
        "[skills] attached %d skill(s) to agent '%s' via %s: %s",
        len(skills),
        label,
        field,
        ", ".join(s.name for s in skills),
    )
    return len(skills)


def _feed_tool_params(
    agent_kwargs: Dict[str, object],
    skills: Iterable[object],
    tool_context: Optional[Dict[str, str]],
    label: str,
) -> None:
    """Hand tool-parameter skills to the tools that read them. Never raises."""
    try:
        from src.services.execution.kernel.skill_tool_context import (
            apply_tool_context,
            collect_tool_context,
        )

        context = collect_tool_context(skills)
        if not context:
            return
        tools = agent_kwargs.get("tools")
        apply_tool_context(
            tools if isinstance(tools, list) else [], context, label=label
        )
        if tool_context is not None:
            tool_context.update(context)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "[skills] could not feed tool parameters for '%s': %s", label, exc
        )


def _add_skill_tools(agent_kwargs: Dict[str, Any], group_ids: List[str]) -> None:
    """Equip the tier-2/3 tools, once.

    Guarded against duplicates because an agent that already carries them —
    from a path that resolved tools itself — would otherwise get two
    ``load_skill`` tools, and a duplicate tool name is how a tool-calling loop
    starts behaving unpredictably.
    """
    try:
        from src.services.tools.skill_tools import build_skill_tools

        tools = list(agent_kwargs.get("tools") or [])
        present = {getattr(t, "name", "") for t in tools}
        tools.extend(
            tool
            for tool in build_skill_tools(group_ids=group_ids)
            if tool.name not in present
        )
        agent_kwargs["tools"] = tools
    except Exception as exc:  # noqa: BLE001
        logger.warning("[skills] could not equip the skill tools: %s", exc)
