"""Builders and patch sets shared by the crew-generation suites."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from unittest.mock import AsyncMock, Mock, patch

from src.services.generation.crews import CrewGenerationService


def build_service():
    """Build a CrewGenerationService with all external deps mocked out."""
    mock_session = Mock()
    with (
        patch("src.services.generation.crews.LLMLogService") as mock_log_svc_cls,
        patch("src.services.generation.crews.LLMLogRepository") as mock_log_repo_cls,
        patch(
            "src.services.generation.crews.CrewGeneratorRepository"
        ) as mock_crew_repo_cls,
    ):
        mock_log_svc = Mock()
        mock_log_repo = Mock()
        mock_crew_repo = Mock()

        mock_log_svc_cls.return_value = mock_log_svc
        mock_log_repo_cls.return_value = mock_log_repo
        mock_crew_repo_cls.return_value = mock_crew_repo

        service = CrewGenerationService(mock_session)
    return service, mock_session, mock_log_svc, mock_crew_repo


def minimal_setup(agents=None, tasks=None):
    """Return a minimal valid crew setup dict."""
    if agents is None:
        agents = [
            {
                "name": "Agent1",
                "role": "r1",
                "goal": "g1",
                "backstory": "b1",
                "tools": ["ToolA"],
            },
        ]
    if tasks is None:
        tasks = [
            {
                "name": "Task1",
                "description": "d1",
                "agent": "Agent1",
                "tools": ["ToolA"],
            },
        ]
    return {"agents": agents, "tasks": tasks}


def allowed_tools():
    return [{"name": "ToolA", "id": "id-a"}, {"name": "ToolB", "id": "id-b"}]


def tool_id_map():
    return {"ToolA": "id-a", "ToolB": "id-b"}


def memory_backends(found=(), error=None):
    """Patch the memory-backend lookup create_crew_complete filters tools by.

    ``found`` is what ``get_by_type`` returns; ``error`` makes it raise.
    """
    service = Mock()
    service.return_value.get_by_type = AsyncMock(return_value=list(found))
    if error is not None:
        service.return_value.get_by_type.side_effect = error
    return patch(
        "src.services.memory.config.backend_service.MemoryBackendService", service
    )


@contextmanager
def crew_complete_patches(service, gtd_return=None, pcs_return=None):
    """Patch create_crew_complete's collaborators; yield their mocks by name.

    ``gtd_return`` is what ``_get_tool_details`` returns and ``pcs_return``
    what ``_process_crew_setup`` returns.
    """
    if pcs_return is None:
        pcs_return = {"agents": [{"name": "A"}], "tasks": [{"name": "T"}]}
    parsed = {
        "agents": [{"name": "A", "role": "r", "goal": "g", "backstory": "b"}],
        "tasks": [{"name": "T"}],
    }
    module = "src.services.generation.crew.complete"
    with (
        patch(f"{module}.ToolService") as ts_cls,
        patch.object(
            service,
            "_get_tool_details",
            new_callable=AsyncMock,
            return_value=gtd_return or [],
        ) as gtd,
        patch.object(
            service,
            "_prepare_prompt_template",
            new_callable=AsyncMock,
            return_value="sys",
        ) as ppt,
        patch(f"{module}.LLMManager") as lm,
        patch(f"{module}.robust_json_parser", return_value=parsed) as rjp,
        patch.object(service, "_process_crew_setup", return_value=pcs_return) as pcs,
    ):
        lm.completion = AsyncMock(return_value="{}")
        yield {
            "ts_cls": ts_cls,
            "gtd": gtd,
            "ppt": ppt,
            "lm": lm,
            "rjp": rjp,
            "pcs": pcs,
        }


def make_plan(
    agents=None, tasks=None, process_type="sequential", complexity="standard"
):
    """Build a plan dict for _generate_crew_plan mock return."""
    if agents is None:
        agents = [{"name": "Agent1", "role": "Specialist"}]
    if tasks is None:
        tasks = [{"name": "Task1", "assigned_agent": "Agent1"}]
    return {
        "agents": agents,
        "tasks": tasks,
        "process_type": process_type,
        "complexity": complexity,
    }


def _task_gen_response():
    response = Mock()
    response.name = "Task1"
    response.description = "Do something"
    response.expected_output = "Result"
    response.tools = []
    response.llm_guardrail = None
    return response


@dataclass
class ProgressiveStubs:
    """What create_crew_progressive's patched collaborators return."""

    plan: dict = field(default_factory=make_plan)
    agent_gen_return: dict = field(
        default_factory=lambda: {
            "name": "Agent1",
            "role": "Specialist",
            "goal": "Do work",
            "backstory": "Expert",
            "advanced_config": {},
        }
    )
    task_gen_response: object = field(default_factory=_task_gen_response)
    agent_saved: dict = field(
        default_factory=lambda: {
            "id": "agent-id-1",
            "name": "Agent1",
            "role": "Specialist",
        }
    )
    task_saved: dict = field(
        default_factory=lambda: {
            "id": "task-id-1",
            "name": "Task1",
            "description": "Do something",
        }
    )
    tool_details: list = field(default_factory=list)


def session_factory_returning(session):
    """``get_isolated_db_session()`` as an async context manager over ``session``."""
    context = AsyncMock()
    context.__aenter__ = AsyncMock(return_value=session)
    context.__aexit__ = AsyncMock(return_value=False)
    return context


@contextmanager
def progressive_patch_context(service, stubs):
    """Patch everything create_crew_progressive reaches; yield the mocks."""
    module = "src.services.generation.crew.progressive"
    with (
        patch(f"{module}.sse_manager") as sse,
        # The local-DB (SQLite) path persists on a private connection, and is
        # the path taken while Lakebase is off.
        patch("src.db.session.get_isolated_db_session") as session_factory,
        patch(
            "src.db.database_router.is_lakebase_enabled",
            new_callable=AsyncMock,
            return_value=False,
        ),
        patch.object(
            service,
            "_generate_crew_plan",
            new_callable=AsyncMock,
            return_value=stubs.plan,
        ) as plan,
        patch(f"{module}.AgentGenerationService") as agent_svc_cls,
        patch(f"{module}.TaskGenerationService") as task_svc_cls,
        patch(f"{module}.CrewGeneratorRepository") as repo_cls,
        patch(f"{module}.ToolService") as tool_svc_cls,
        patch.object(
            service,
            "_get_tool_details",
            new_callable=AsyncMock,
            return_value=stubs.tool_details,
        ) as gtd,
    ):
        sse.broadcast_to_job = AsyncMock()
        session = AsyncMock()
        session_factory.return_value = session_factory_returning(session)
        agent_gen = AsyncMock()
        agent_gen.generate_agent = AsyncMock(return_value=stubs.agent_gen_return)
        agent_svc_cls.return_value = agent_gen
        task_gen = AsyncMock()
        task_gen.generate_task = AsyncMock(return_value=stubs.task_gen_response)
        task_svc_cls.return_value = task_gen
        repo = AsyncMock()
        repo.create_single_agent = AsyncMock(return_value=stubs.agent_saved)
        repo.create_single_task = AsyncMock(return_value=stubs.task_saved)
        repo_cls.return_value = repo
        yield {
            "sse": sse,
            "session_factory": session_factory,
            "session": session,
            "plan": plan,
            "agent_svc_cls": agent_svc_cls,
            "agent_gen": agent_gen,
            "task_svc_cls": task_svc_cls,
            "task_gen": task_gen,
            "repo_cls": repo_cls,
            "repo": repo,
            "tool_svc_cls": tool_svc_cls,
            "gtd": gtd,
        }


class ProgressiveGenerationCase:
    """Shared setup for the create_crew_progressive suites (not collected)."""

    def setup_method(self):
        self.service, self.session, self.log_svc, self.crew_repo = build_service()

    def _make_progressive_request(self, **fields):
        """Create a mock CrewStreamingRequest; keyword arguments override fields.

        auto_execute defaults to False (AgentBuilder: generate-only) so the
        backend run branch is skipped; ChatMode tests pass auto_execute=True.
        chat_mode_type defaults to "research" here (the crew-building path these
        tests exercise) — the real schema default is "chat", which combined with
        auto_execute short-circuits into _run_chat_fast_path before any planning.
        Every run-setting attribute is set because a bare Mock would make
        ``getattr(req, "auto_execute", False)`` truthy and ``request.mcp_servers``
        (or ``skills``, which build_crew_config_from_generated iterates) a
        non-iterable Mock.
        """
        values = {
            "prompt": "build a crew",
            "model": "test-model",
            "tools": [],
            "original_prompt": None,
            "auto_execute": False,
            "session_id": None,
            "memory_workspace_scope": True,
            "disable_memory": False,
            "mcp_servers": [],
            "agentbricks_endpoints": [],
            "knowledge_file_paths": [],
            "image_assets": [],
            "skills": [],
            "chat_mode_type": "research",
        }
        unknown = sorted(set(fields) - set(values))
        if unknown:
            raise TypeError(f"not a CrewStreamingRequest field: {unknown}")
        values.update(fields)
        req = Mock()
        for name, value in values.items():
            setattr(req, name, value)
        return req

    def _progressive_patches(self, **stubs):
        """Patch create_crew_progressive's collaborators (see ProgressiveStubs)."""
        return progressive_patch_context(self.service, ProgressiveStubs(**stubs))
