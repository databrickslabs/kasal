"""PromptOptimizationService: applying a run, reverting it from its before-image, and syncing crew nodes."""

import contextlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.catalog.agents import AgentService
from src.services.catalog.tasks import TaskService
from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization import runs as runs_mod
from src.services.prompt_optimization.service import PromptOptimizationService

from .support import attach_run_repo, forward_to, group


class TestApplyIsReversible:
    """A crew apply overwrites live agent/task prompt text. Crew-level GEPA gain
    INVERTS with team size (measured positive at 2 agents, negative at 10), so a
    good-looking proposal can permanently degrade a large crew — apply must take
    a before-image and revert must restore it."""

    @staticmethod
    async def _completed_crew_run(repo, optimized=None):
        await repo.create(
            {
                "id": "c1",
                "kind": "crew",
                "target_name": "crew:Research",
                "crew_id": "crew-uuid",
                "status": "completed",
                "group_id": "grp1",
                "optimized_template": "[AGENT a1]\nROLE: New role",
                "baseline_fields": {"agent.a1.role": "Old role"},
                "optimized_fields": optimized
                or {"agent.a1.role": "New role", "task.t1.description": "New desc"},
            }
        )

    @staticmethod
    def _entity_repos(agent_current="LIVE role", task_current="LIVE desc"):
        """Agent/task repositories whose CURRENT values differ from the run's
        baseline — the before-image must capture what is actually overwritten,
        not what the run started from.

        ``group_id`` matches the run's ("grp1"): apply and revert now go through
        AgentService/TaskService, which refuse an entity outside the caller's group.
        """
        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(
            return_value=SimpleNamespace(id="a1", role=agent_current, group_id="grp1")
        )
        agent_repo.update = AsyncMock(return_value=True)
        task_repo = MagicMock()
        task_repo.get = AsyncMock(
            return_value=SimpleNamespace(
                id="t1", description=task_current, group_id="grp1"
            )
        )
        task_repo.update = AsyncMock(return_value=True)
        return agent_repo, task_repo

    @contextlib.contextmanager
    def _patched_entity_repos(self, agent_repo, task_repo):
        """Stub the SERVICE methods apply/revert now go through.

        These used to patch AgentRepository/TaskRepository, because the optimiser
        called them directly. It goes through AgentService/TaskService now (for the
        group check), so the seam moved up one layer — the fakes still carry the
        agent/task rows, they are just reached via the service.
        """
        with (
            patch.object(
                AgentService,
                "get_with_group_check",
                new=AsyncMock(side_effect=lambda i, g: agent_repo.get.return_value),
            ),
            patch.object(
                TaskService,
                "get_with_group_check",
                new=AsyncMock(side_effect=lambda i, g: task_repo.get.return_value),
            ),
            # Real async funcs, not AsyncMock(side_effect=lambda ...): a lambda
            # returning a coroutine leaves it un-awaited, so the tests'
            # assert_awaited_* on the repo mock would never see the call.
            patch.object(
                AgentService,
                "update_prompt_text_with_group_check",
                new=forward_to(agent_repo.update),
            ),
            patch.object(
                TaskService,
                "update_prompt_text_with_group_check",
                new=forward_to(task_repo.update),
            ),
        ):
            yield

    @pytest.mark.asyncio
    async def test_crew_apply_snapshots_the_live_values(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await self._completed_crew_run(repo)
        agent_repo, task_repo = self._entity_repos()
        with self._patched_entity_repos(agent_repo, task_repo):
            result = await svc.apply_run("c1", group("grp1"))
        assert result["applied"] is True
        row = repo.rows["c1"]
        # The before-image is the LIVE value, not the run's stale baseline.
        assert row.before_image == {
            "agent.a1.role": "LIVE role",
            "task.t1.description": "LIVE desc",
        }
        assert row.applied is True
        assert row.applied_at is not None
        assert row.applied_by == "user@example.com"
        agent_repo.update.assert_awaited_once_with("a1", {"role": "New role"})
        task_repo.update.assert_awaited_once_with("t1", {"description": "New desc"})

    @pytest.mark.asyncio
    async def test_revert_writes_the_before_image_back(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await self._completed_crew_run(repo)
        agent_repo, task_repo = self._entity_repos()
        with self._patched_entity_repos(agent_repo, task_repo):
            await svc.apply_run("c1", group("grp1"))
            agent_repo.update.reset_mock()
            task_repo.update.reset_mock()
            result = await svc.revert_run("c1", group("grp1"))
        assert result["reverted"] is True
        assert result["applied"] is False
        assert result["restored"] == 2
        agent_repo.update.assert_awaited_once_with("a1", {"role": "LIVE role"})
        task_repo.update.assert_awaited_once_with("t1", {"description": "LIVE desc"})
        row = repo.rows["c1"]
        assert row.applied is False
        # CONSUMED: a second revert would push a stale snapshot over fresh edits.
        assert row.before_image is None
        assert row.applied_at is None

    @pytest.mark.asyncio
    async def test_second_revert_is_refused(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await self._completed_crew_run(repo)
        agent_repo, task_repo = self._entity_repos()
        with self._patched_entity_repos(agent_repo, task_repo):
            await svc.apply_run("c1", group("grp1"))
            await svc.revert_run("c1", group("grp1"))
            with pytest.raises(ValueError, match="has not been applied"):
                await svc.revert_run("c1", group("grp1"))

    @pytest.mark.asyncio
    async def test_revert_refuses_a_run_applied_without_a_before_image(self):
        """Rows written by an older backend carry no snapshot — refuse loudly
        rather than pretend a revert happened."""
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "legacy",
                "kind": "crew",
                "target_name": "crew:Old",
                "status": "completed",
                "group_id": "grp1",
                "applied": True,
                "before_image": None,
            }
        )
        with pytest.raises(ValueError, match="no before-image"):
            await svc.revert_run("legacy", group("grp1"))

    @pytest.mark.asyncio
    async def test_revert_is_group_scoped(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "x1",
                "target_name": "detect_intent",
                "status": "completed",
                "group_id": "grp1",
                "applied": True,
                "before_image": {"template": "OLD"},
            }
        )
        with pytest.raises(ValueError, match="not found"):
            await svc.revert_run("x1", group("other"))

    @pytest.mark.asyncio
    async def test_template_apply_and_revert_round_trip(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "t1",
                "kind": "template",
                "target_name": "detect_intent",
                "status": "completed",
                "group_id": "grp1",
                "optimized_template": "NEW TEMPLATE",
            }
        )
        template_service = MagicMock()
        template_service.find_by_name_with_group_check = AsyncMock(
            return_value=SimpleNamespace(id=7, template="CURRENT TEMPLATE")
        )
        template_service.update_with_group_check = AsyncMock(
            return_value=SimpleNamespace(id=7)
        )
        with patch.object(runs_mod, "TemplateService", return_value=template_service):
            await svc.apply_run("t1", group("grp1"))
            assert repo.rows["t1"].before_image == {"template": "CURRENT TEMPLATE"}
            await svc.revert_run("t1", group("grp1"))
        last = template_service.update_with_group_check.await_args
        assert last.args[1].template == "CURRENT TEMPLATE"
        assert repo.rows["t1"].applied is False

    @pytest.mark.asyncio
    async def test_revertible_flag_tracks_the_before_image(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await self._completed_crew_run(repo)
        assert (await svc.get_run("c1", group("grp1")))["revertible"] is False
        agent_repo, task_repo = self._entity_repos()
        with self._patched_entity_repos(agent_repo, task_repo):
            await svc.apply_run("c1", group("grp1"))
            assert (await svc.get_run("c1", group("grp1")))["revertible"] is True
            await svc.revert_run("c1", group("grp1"))
        assert (await svc.get_run("c1", group("grp1")))["revertible"] is False

    @pytest.mark.asyncio
    async def test_apply_survives_a_restart(self):
        """The whole point of the durable row: the in-process cache is empty
        (as after `--reload`) and the proposal is still appliable."""
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await self._completed_crew_run(repo)
        assert run_state_mod._RUNS == {}
        agent_repo, task_repo = self._entity_repos()
        with self._patched_entity_repos(agent_repo, task_repo):
            result = await svc.apply_run("c1", group("grp1"))
        assert result["applied"] is True


class TestCrewNodeSync:
    """A crew's graph is stored TWICE: the agents/tasks rows, and a
    denormalised copy in ``crews.nodes`` that the canvas renders and the JSON
    export serialises. Applying to only the rows reported success while the
    canvas still showed the old prompts — real change, invisible where the user
    looks for it. Revert has the same shape mirrored.
    """

    @staticmethod
    def _crew(nodes):
        return SimpleNamespace(nodes=nodes)

    @staticmethod
    def _nodes():
        return [
            {
                "type": "agentNode",
                "data": {"agentId": "a1", "role": "Old role", "goal": "Old goal"},
            },
            {
                "type": "taskNode",
                "data": {
                    "taskId": "t1",
                    "description": "Old description",
                    "expected_output": "Old output",
                },
            },
            {
                "type": "taskNode",
                "data": {"taskId": "other", "description": "Untouched"},
            },
        ]

    @pytest.mark.asyncio
    async def test_apply_patches_the_matching_nodes(self, monkeypatch):
        import src.services.catalog.crews as crew_service_module

        crew = self._crew(self._nodes())
        committed = {"n": 0}

        class FakeRepo:
            def __init__(self, session):
                pass

            async def get(self, _id):
                return crew

        class FakeSession:
            async def commit(self):
                committed["n"] += 1

        monkeypatch.setattr(crew_service_module, "CrewService", FakeRepo)
        svc = PromptOptimizationService.__new__(PromptOptimizationService)
        svc.session = FakeSession()

        patched = await svc._sync_crew_nodes(
            "11dc3d57-8798-4b59-8d70-9f504f03ecef",
            {
                ("agent", "a1"): {"goal": "New goal"},
                ("task", "t1"): {"expected_output": "New output"},
            },
        )

        assert patched == 2
        assert committed["n"] == 1
        by_id = {
            (n["data"].get("agentId") or n["data"].get("taskId")): n["data"]
            for n in crew.nodes
        }
        assert by_id["a1"]["goal"] == "New goal"
        assert by_id["a1"]["role"] == "Old role", "untouched fields survive"
        assert by_id["t1"]["expected_output"] == "New output"
        assert by_id["t1"]["description"] == "Old description"
        assert by_id["other"]["description"] == "Untouched", "other tasks untouched"

    @pytest.mark.asyncio
    async def test_sync_is_best_effort_and_never_raises(self, monkeypatch):
        """The rows are the system of record and are already written by the time
        this runs, so a snapshot failure must not fail or half-undo the apply."""
        import src.services.catalog.crews as crew_service_module

        class ExplodingRepo:
            def __init__(self, session):
                pass

            async def get(self, _id):
                raise RuntimeError("crew table on fire")

        monkeypatch.setattr(crew_service_module, "CrewService", ExplodingRepo)
        svc = PromptOptimizationService.__new__(PromptOptimizationService)
        svc.session = SimpleNamespace()

        result = await svc._sync_crew_nodes("some-crew", {("task", "t1"): {"x": "y"}})
        assert result == 0

    @pytest.mark.asyncio
    async def test_no_crew_or_no_changes_is_a_noop(self):
        svc = PromptOptimizationService.__new__(PromptOptimizationService)
        svc.session = SimpleNamespace()
        assert await svc._sync_crew_nodes(None, {("task", "t"): {"a": "b"}}) == 0
        assert await svc._sync_crew_nodes("crew-1", {}) == 0
