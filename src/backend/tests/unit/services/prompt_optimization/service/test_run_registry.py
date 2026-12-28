"""PromptOptimizationService: durable runs, their live counters, cancel, delete and settling."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization.service import PromptOptimizationService

from .support import attach_run_repo, group


class TestRunRegistryBehaviors:
    def test_public_fields_expose_progress_chips(self):
        assert "human_feedback_count" in run_state_mod._PUBLIC_FIELDS
        assert "candidates_tried" in run_state_mod._PUBLIC_FIELDS
        assert "executions_used" in run_state_mod._PUBLIC_FIELDS

    @pytest.mark.asyncio
    async def test_get_run_never_leaks_internal_keys(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "r1",
                "target_name": "detect_intent",
                "status": "running",
                "group_id": "grp1",
            }
        )
        # The in-process entry carries un-serializable internals; the projection
        # must never surface them (the task handle would break the response).
        run_state_mod._RUNS["r1"] = {
            "run_id": "r1",
            "status": "running",
            "group_id": "grp1",
            "task": object(),
            "cancel_requested": False,
        }
        run = await svc.get_run("r1", group("grp1"))
        assert "task" not in run
        assert "cancel_requested" not in run
        assert set(run) == set(run_state_mod._PUBLIC_FIELDS)

    @pytest.mark.asyncio
    async def test_list_runs_sorts_descending_and_returns_aware_timestamps(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        # Rows store NAIVE utc (the models' convention).
        await repo.create(
            {
                "id": "old",
                "status": "completed",
                "group_id": "grp1",
                "created_at": datetime.utcnow() - timedelta(minutes=5),
                "updated_at": datetime.utcnow(),
            }
        )
        await repo.create(
            {
                "id": "new",
                "status": "completed",
                "group_id": "grp1",
                "created_at": datetime.utcnow(),
                "updated_at": datetime.utcnow(),
            }
        )
        runs = await svc.list_runs(group("grp1"))
        assert [r["run_id"] for r in runs] == ["new", "old"]
        # tz-AWARE on the way out so browsers localize (a naive stamp rendered a
        # 01:20 local run as "11:20 PM" — observed live).
        assert runs[0]["created_at"].tzinfo is not None

    @pytest.mark.asyncio
    async def test_live_counters_overlay_the_row(self):
        """The worker thread bumps counters in memory between heartbeats — a
        read must show those, not the row's lagging values."""
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "r1",
                "status": "running",
                "group_id": "grp1",
                "executions_used": 1,
                "candidates_tried": 1,
            }
        )
        run_state_mod._RUNS["r1"] = {
            "run_id": "r1",
            "status": "running",
            "group_id": "grp1",
            "executions_used": 4,
            "candidates_tried": 3,
        }
        run = await svc.get_run("r1", group("grp1"))
        assert run["executions_used"] == 4
        assert run["candidates_tried"] == 3

    @pytest.mark.asyncio
    async def test_live_counters_do_not_cross_groups(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {"id": "r1", "status": "running", "group_id": "grp1", "executions_used": 1}
        )
        # A cache entry recorded under a DIFFERENT group must not be overlaid.
        run_state_mod._RUNS["r1"] = {
            "run_id": "r1",
            "status": "running",
            "group_id": "other",
            "executions_used": 99,
        }
        run = await svc.get_run("r1", group("grp1"))
        assert run["executions_used"] == 1

    @pytest.mark.asyncio
    async def test_cancel_run_transitions_and_guards(self):
        svc = PromptOptimizationService(MagicMock())
        repo, persist = attach_run_repo(svc)
        await repo.create({"id": "r1", "status": "running", "group_id": "grp1"})
        run_state_mod._RUNS["r1"] = {
            "run_id": "r1",
            "status": "running",
            "group_id": "grp1",
        }
        with persist:
            result = await svc.cancel_run("r1", group("grp1"))
            assert result["cancelling"] is True
            assert run_state_mod._RUNS["r1"]["cancel_requested"] is True

            await repo.update_fields("r1", {"status": "completed"})
            with pytest.raises(ValueError, match="not active"):
                await svc.cancel_run("r1", group("grp1"))
            with pytest.raises(ValueError, match="not found"):
                await svc.cancel_run("missing", group("grp1"))

    @pytest.mark.asyncio
    async def test_delete_run_removes_row_and_cache_group_scoped(self):
        svc = PromptOptimizationService(MagicMock())
        repo, persist = attach_run_repo(svc)
        await repo.create({"id": "r1", "status": "pending", "group_id": "grp1"})
        run_state_mod._RUNS["r1"] = {
            "run_id": "r1",
            "status": "pending",
            "group_id": "grp1",
        }
        with persist:
            # Wrong group cannot delete it.
            other = await svc.delete_run("r1", group("other"))
            assert other["deleted"] is False
            assert "r1" in repo.rows

            # Owning group deletes the row and evicts the cache entry.
            result = await svc.delete_run("r1", group("grp1"))
            assert result["deleted"] is True
            assert "r1" not in repo.rows
            assert "r1" not in run_state_mod._RUNS

            # Deleting a missing run is idempotent, not an error.
            again = await svc.delete_run("r1", group("grp1"))
            assert again["deleted"] is False

    @pytest.mark.asyncio
    async def test_cancel_settles_a_run_orphaned_by_a_restart(self):
        """Active in the DB but absent from this process: nothing to signal, so
        the record is settled instead of hanging at 'running' forever."""
        svc = PromptOptimizationService(MagicMock())
        repo, persist = attach_run_repo(svc)
        await repo.create({"id": "r1", "status": "running", "group_id": "grp1"})
        with persist:
            result = await svc.cancel_run("r1", group("grp1"))
        assert result["cancelling"] is True
        assert repo.rows["r1"].status == "cancelled"

    @pytest.mark.asyncio
    async def test_stale_active_run_is_failed_on_read(self):
        """A run whose heartbeat died with its backend must not keep the UI's
        'run in progress' lock engaged forever."""
        svc = PromptOptimizationService(MagicMock())
        repo, persist = attach_run_repo(svc)
        await repo.create(
            {
                "id": "dead",
                "status": "running",
                "group_id": "grp1",
                "updated_at": datetime.utcnow()
                - timedelta(seconds=run_state_mod.RUN_STALE_SECONDS + 60),
            }
        )
        with persist:
            runs = await svc.list_runs(group("grp1"))
        assert runs[0]["status"] == "failed"
        assert "restarted" in runs[0]["error"]

    @pytest.mark.asyncio
    async def test_long_running_live_run_is_never_settled(self):
        """A legitimately long crew run (hours) is in _RUNS, so a lagging
        heartbeat must not be mistaken for an orphan."""
        svc = PromptOptimizationService(MagicMock())
        repo, persist = attach_run_repo(svc)
        await repo.create(
            {
                "id": "slow",
                "status": "running",
                "group_id": "grp1",
                "updated_at": datetime.utcnow()
                - timedelta(seconds=run_state_mod.RUN_STALE_SECONDS + 60),
            }
        )
        run_state_mod._RUNS["slow"] = {
            "run_id": "slow",
            "status": "running",
            "group_id": "grp1",
        }
        with persist:
            runs = await svc.list_runs(group("grp1"))
        assert runs[0]["status"] == "running"
        assert repo.rows["slow"].status == "running"

    @pytest.mark.asyncio
    async def test_cached_run_with_finished_task_is_settled(self):
        """A run whose task DIED before writing a terminal status is still in
        _RUNS, but its task is done — it must be settled, not treated as alive
        forever (the bug that wedged the UI's 'run in progress' lock until a
        manual DB delete)."""
        svc = PromptOptimizationService(MagicMock())
        repo, persist = attach_run_repo(svc)
        await repo.create(
            {
                "id": "dead_task",
                "status": "running",
                "group_id": "grp1",
                "updated_at": datetime.utcnow()
                - timedelta(seconds=run_state_mod.RUN_STALE_SECONDS + 60),
            }
        )
        done_task = asyncio.get_event_loop().create_future()
        done_task.set_result(None)  # a finished task
        run_state_mod._RUNS["dead_task"] = {
            "run_id": "dead_task",
            "status": "running",
            "group_id": "grp1",
            "task": done_task,
        }
        with persist:
            runs = await svc.list_runs(group("grp1"))
        assert runs[0]["status"] == "failed"
        assert repo.rows["dead_task"].status == "failed"

    def test_prune_keeps_active_runs(self):

        base = datetime.now(timezone.utc)
        for i in range(run_state_mod._MAX_KEPT_RUNS + 5):
            run_state_mod._RUNS[f"r{i}"] = {
                "run_id": f"r{i}",
                "status": "completed" if i else "running",
                "group_id": "grp1",
                "created_at": base + timedelta(seconds=i),
            }
        PromptOptimizationService._prune_runs()
        assert len(run_state_mod._RUNS) == run_state_mod._MAX_KEPT_RUNS
        assert "r0" in run_state_mod._RUNS  # the running one survived pruning
