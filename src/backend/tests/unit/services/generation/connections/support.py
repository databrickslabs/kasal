"""Builders and patch targets shared by the ConnectionService tests."""

from src.schemas.connection import Agent, ConnectionRequest, Task

SENTINEL = object()


def make_agent(
    name="Agent1", role="Researcher", goal="Research", backstory=None, tools=None
):
    return Agent(name=name, role=role, goal=goal, backstory=backstory, tools=tools)


def make_task(
    name="Task1", description="Do stuff", expected_output=None, tools=None, context=None
):
    return Task(
        name=name,
        description=description,
        expected_output=expected_output,
        tools=tools,
        context=context,
    )


def make_request(agents=None, tasks=None, model=SENTINEL, instructions=None):
    """Build a ConnectionRequest. Pass model="" explicitly to get an empty model."""
    if model is SENTINEL:
        model = "gpt-4-turbo"
    return ConnectionRequest(
        agents=agents or [make_agent()],
        tasks=tasks or [make_task()],
        model=model,
        instructions=instructions,
    )


def valid_response_data(task_names=None, agent_name="Agent1"):
    """Return a well-formed response dict that passes validation."""
    task_names = task_names or ["Task1"]
    return {
        "assignments": [
            {
                "agent_name": agent_name,
                "tasks": [{"task_name": tn, "reasoning": "fits"} for tn in task_names],
            }
        ],
        "dependencies": [],
        "explanation": "All tasks assigned.",
    }


# Patch paths -- local imports in generate_connections use these modules
AUTH_PATCH = "src.utils.databricks_auth.get_auth_context"


LLM_MANAGER_PATCH = "src.services.generation.connections.LLMManager"


JSON_PARSER_PATCH = "src.services.generation.connections.robust_json_parser"


TEMPLATE_SVC_PATCH = "src.services.generation.connections.TemplateService"


TEMPLATE_REPO_PATCH = "src.repositories.template_repository.TemplateRepository"


AIOHTTP_SESSION_PATCH = "aiohttp.ClientSession"
