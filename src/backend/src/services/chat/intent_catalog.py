"""Routes for the intents that work with saved crews and flows, and the chat commands.

Each handler answers one intent with the result dict the chat surface renders.
The shapes are the wire contract: change a key here and the canvas stops
recognising the result.
"""

from typing import Awaitable, Callable, Dict, Literal, Mapping

from src.models.crew import Crew
from src.models.flow import Flow
from src.schemas.dispatcher import IntentType
from src.services.chat.catalog_delete import can_delete, delete_from_chat
from src.services.chat.name_match import match_by_name
from src.services.chat.slash_commands import help_text

from .route_context import RouteContext

CATALOG_INTENTS = frozenset(
    {
        IntentType.EXECUTE_CREW,
        IntentType.EXECUTE_FLOW,
        IntentType.CONFIGURE_CREW,
        IntentType.CATALOG_LIST,
        IntentType.CATALOG_LOAD,
        IntentType.CATALOG_SAVE,
        IntentType.CATALOG_SCHEDULE,
        IntentType.CATALOG_HELP,
        IntentType.FLOW_LIST,
        IntentType.FLOW_LOAD,
        IntentType.FLOW_SAVE,
        IntentType.CATALOG_DELETE,
        IntentType.FLOW_DELETE,
    }
)


def crew_plan(crew: Crew) -> Dict[str, object]:
    """The saved crew as the canvas loads it."""
    return {
        "id": str(crew.id),
        "name": crew.name,
        "nodes": crew.nodes or [],
        "edges": crew.edges or [],
        "process": crew.process,
        "memory": crew.memory,
        "verbose": crew.verbose,
        "max_rpm": crew.max_rpm,
    }


def flow_payload(flow: Flow) -> Dict[str, object]:
    """The saved flow as the canvas loads it."""
    return {
        "id": str(flow.id),
        "name": flow.name,
        "nodes": flow.nodes or [],
        "edges": flow.edges or [],
        "flow_config": flow.flow_config or {},
    }


def unknown_result() -> Dict[str, object]:
    """The reply when no intent matched: ask the user to say what they meant."""
    return {
        "type": "unknown",
        "message": "I'm not sure what you'd like me to create. Could you please clarify if you want me to generate a task, agent, crew, or plan?",
        "suggestions": [
            "Create a task: 'I need a task to...'",
            "Generate an agent: 'Create an agent that can...'",
            "Build a crew: 'Build a team that can...'",
            "Create a plan: 'Create a plan for...'",
        ],
    }


def _arg(info: Mapping[str, object]) -> str:
    """The command's ``args`` text, stripped. Anything that is not text is empty."""
    value = info.get("args", "")
    return value.strip() if isinstance(value, str) else ""


def _crew_summary(crew: Crew) -> Dict[str, object]:
    """A crew as the list views show it, with its counts."""
    return {
        "id": str(crew.id),
        "name": crew.name,
        "agent_count": len(crew.agent_ids) if crew.agent_ids else 0,
        "task_count": len(crew.task_ids) if crew.task_ids else 0,
    }


def _flow_summary(flow: Flow) -> Dict[str, object]:
    """A flow as the list views show it, with its node count."""
    return {
        "id": str(flow.id),
        "name": flow.name,
        "node_count": (len(flow.nodes) if flow.nodes else 0),
    }


async def _execute_crew(ctx: RouteContext) -> Dict[str, object]:
    run_name = _arg(ctx.extracted_info)
    crews = await ctx.catalog_service.find_by_group(ctx.group_context)
    if not run_name:
        # No name — execute whatever is on the canvas
        return {
            "type": "execute_crew",
            "plan": None,
            "message": "Executing crew on canvas...",
        }
    crew, matches = match_by_name(crews, run_name)
    if crew is not None:
        return {
            "type": "execute_crew",
            "plan": crew_plan(crew),
            "message": f"Loading and executing crew '{crew.name}'...",
        }
    if matches:
        return {
            "type": "catalog_list",
            "plans": [{"id": str(c.id), "name": c.name} for c in matches],
            "message": f"Multiple crews match '{run_name}'. Please be more specific:",
        }
    return {
        "type": "execute_crew",
        "plan": None,
        "message": f"No crew found matching '{run_name}'.",
    }


async def _execute_flow(ctx: RouteContext) -> Dict[str, object]:
    run_name = _arg(ctx.extracted_info)
    flows = await ctx.flow_service.get_all_flows_for_group(ctx.group_context)
    if not run_name:
        # No name — execute whatever is on the canvas
        return {
            "type": "execute_flow",
            "flow": None,
            "message": "Executing flow on canvas...",
        }
    flow, flow_matches = match_by_name(flows, run_name)
    if flow is not None:
        return {
            "type": "execute_flow",
            "flow": flow_payload(flow),
            "message": f"Loading and executing flow '{flow.name}'...",
        }
    if flow_matches:
        return {
            "type": "flow_list",
            "flows": [{"id": str(f.id), "name": f.name} for f in flow_matches],
            "message": f"Multiple flows match '{run_name}'. Please be more specific:",
        }
    return {
        "type": "execute_flow",
        "flow": None,
        "message": f"No flow found matching '{run_name}'.",
    }


async def _configure_crew(ctx: RouteContext) -> Dict[str, object]:
    config_type = ctx.extracted_info.get("config_type", "general")
    return {
        "type": "configure_crew",
        "config_type": config_type,
        "message": f"Opening configuration dialog for {config_type} settings.",
        "actions": {
            "open_llm_dialog": config_type in ["llm", "general"],
            "open_maxr_dialog": config_type in ["maxr", "general"],
            "open_tools_dialog": config_type in ["tools", "general"],
        },
        "extracted_info": ctx.extracted_info,
    }


async def _catalog_list(ctx: RouteContext) -> Dict[str, object]:
    crews = await ctx.catalog_service.find_by_group(ctx.group_context)
    return {
        "type": "catalog_list",
        "plans": [
            {
                "id": str(c.id),
                "name": c.name,
                "agent_count": len(c.agent_ids) if c.agent_ids else 0,
                "task_count": len(c.task_ids) if c.task_ids else 0,
                "created_at": (c.created_at.isoformat() if c.created_at else None),
                "updated_at": (c.updated_at.isoformat() if c.updated_at else None),
            }
            for c in crews
        ],
        "message": f"Found {len(crews)} plan(s) in your catalog.",
    }


async def _catalog_load(ctx: RouteContext) -> Dict[str, object]:
    search_name = _arg(ctx.extracted_info)
    crews = await ctx.catalog_service.find_by_group(ctx.group_context)
    if not search_name:
        # No name provided — return the list instead
        return {
            "type": "catalog_list",
            "plans": [_crew_summary(c) for c in crews],
            "message": "No plan name specified. Here are your available plans:",
        }
    # Search by name (case-insensitive partial match)
    crew, matches = match_by_name(crews, search_name)
    if crew is not None:
        # Several matches sharing one name: the most recent.
        recent = " (most recent)" if len(matches) > 1 else ""
        return {
            "type": "catalog_load",
            "plan": crew_plan(crew),
            "message": f"Loaded plan '{crew.name}'{recent} onto the canvas.",
        }
    if matches:
        return {
            "type": "catalog_list",
            "plans": [{"id": str(c.id), "name": c.name} for c in matches],
            "message": f"Multiple plans match '{search_name}'. Please be more specific:",
        }
    return {
        "type": "catalog_load",
        "plan": None,
        "message": f"No plan found matching '{search_name}'.",
    }


async def _catalog_save(ctx: RouteContext) -> Dict[str, object]:
    save_name = _arg(ctx.extracted_info)
    return {
        "type": "catalog_save",
        "action": "open_save_dialog",
        "suggested_name": save_name or None,
        "message": (
            f"Saving crew '{save_name}'..." if save_name else "Opening save dialog..."
        ),
    }


async def _catalog_schedule(ctx: RouteContext) -> Dict[str, object]:
    return {
        "type": "catalog_schedule",
        "action": "open_schedule_dialog",
        "message": "Opening schedule dialog...",
    }


async def _catalog_help(ctx: RouteContext) -> Dict[str, object]:
    # Command-specific usage help (e.g. bare /list without qualifier)
    command_help = ctx.extracted_info.get("command_help", "")
    # Invalid/unrecognized command prefix
    invalid = ctx.extracted_info.get("invalid_command", False)
    invalid_cmd = ctx.extracted_info.get("command", "")
    invalid_prefix = f"Unknown command `{invalid_cmd}`.\n\n" if invalid else ""

    full_help = help_text(can_delete(ctx.group_context))
    if command_help:
        # Show only the command-specific usage hint
        message: object = command_help
    elif invalid_prefix:
        message = f"{invalid_prefix}{full_help}"
    else:
        message = full_help
    return {"type": "catalog_help", "message": message}


async def _flow_list(ctx: RouteContext) -> Dict[str, object]:
    flows = await ctx.flow_service.get_all_flows_for_group(ctx.group_context)
    return {
        "type": "flow_list",
        "flows": [
            {
                "id": str(f.id),
                "name": f.name,
                "node_count": (len(f.nodes) if f.nodes else 0),
                "created_at": (f.created_at.isoformat() if f.created_at else None),
                "updated_at": (f.updated_at.isoformat() if f.updated_at else None),
            }
            for f in flows
        ],
        "message": f"Found {len(flows)} flow(s) in your catalog.",
    }


async def _flow_load(ctx: RouteContext) -> Dict[str, object]:
    search_name = _arg(ctx.extracted_info)
    flows = await ctx.flow_service.get_all_flows_for_group(ctx.group_context)
    if not search_name:
        # No name provided — return the list instead
        return {
            "type": "flow_list",
            "flows": [_flow_summary(f) for f in flows],
            "message": "No flow name specified. Here are your available flows:",
        }
    # Search by name (case-insensitive partial match)
    flow, flow_matches = match_by_name(flows, search_name)
    if flow is not None:
        # Several flow_matches sharing one name: the most recent.
        recent = " (most recent)" if len(flow_matches) > 1 else ""
        return {
            "type": "flow_load",
            "flow": flow_payload(flow),
            "message": f"Loaded flow '{flow.name}'{recent} onto the canvas.",
        }
    if flow_matches:
        return {
            "type": "flow_list",
            "flows": [{"id": str(f.id), "name": f.name} for f in flow_matches],
            "message": f"Multiple flows match '{search_name}'. Please be more specific:",
        }
    return {
        "type": "flow_load",
        "flow": None,
        "message": f"No flow found matching '{search_name}'.",
    }


async def _flow_save(ctx: RouteContext) -> Dict[str, object]:
    save_name = _arg(ctx.extracted_info)
    return {
        "type": "flow_save",
        "action": "open_save_flow_dialog",
        "suggested_name": save_name or None,
        "message": (
            f"Saving flow '{save_name}'..."
            if save_name
            else "Opening save flow dialog..."
        ),
    }


async def _delete(ctx: RouteContext) -> Mapping[str, object]:
    kind: Literal["crew", "flow"] = (
        "crew" if ctx.intent == IntentType.CATALOG_DELETE else "flow"
    )
    # Unstripped on purpose: the delete matcher takes the exact name or id.
    raw = ctx.extracted_info.get("args", "")
    return await delete_from_chat(
        kind,
        raw if isinstance(raw, str) else "",
        ctx.group_context,
        ctx.catalog_service,
        ctx.flow_service,
        ctx.source,  # only a typed command deletes
    )


_HANDLERS: Dict[
    IntentType, Callable[[RouteContext], Awaitable[Mapping[str, object]]]
] = {
    IntentType.EXECUTE_CREW: _execute_crew,
    IntentType.EXECUTE_FLOW: _execute_flow,
    IntentType.CONFIGURE_CREW: _configure_crew,
    IntentType.CATALOG_LIST: _catalog_list,
    IntentType.CATALOG_LOAD: _catalog_load,
    IntentType.CATALOG_SAVE: _catalog_save,
    IntentType.CATALOG_SCHEDULE: _catalog_schedule,
    IntentType.CATALOG_HELP: _catalog_help,
    IntentType.FLOW_LIST: _flow_list,
    IntentType.FLOW_LOAD: _flow_load,
    IntentType.FLOW_SAVE: _flow_save,
    IntentType.CATALOG_DELETE: _delete,
    IntentType.FLOW_DELETE: _delete,
}


async def run_catalog_intent(ctx: RouteContext) -> Mapping[str, object]:
    """Answer a catalog, flow or chat-command intent (see ``CATALOG_INTENTS``)."""
    handler = _HANDLERS.get(ctx.intent)
    if handler is None:
        return unknown_result()
    return await handler(ctx)
