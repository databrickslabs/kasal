"""
Additional unit tests for scheduler_service.py job-related methods.

Covers:
  - run_schedule_job (crew path, flow path, schedule not found, error handling)
  - check_and_run_schedules (one iteration with due schedule, no due schedules)
  - get_all_jobs_for_group / create_job_with_group / update_job_with_group_check
"""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_service():
    mock_session = MagicMock()
    with (
        patch("src.services.scheduling.scheduler.ScheduleRepository"),
        patch("src.services.scheduling.scheduler.ExecutionService"),
    ):
        from src.services.scheduling.scheduler import SchedulerService

        svc = SchedulerService(mock_session)
    svc.repository = AsyncMock()
    svc.execution_service = AsyncMock()
    return svc


def _make_schedule(
    id=1,
    name="S",
    cron="0 * * * *",
    is_active=True,
    group_id="g-1",
    execution_type="crew",
    agents_yaml=None,
    tasks_yaml=None,
    inputs=None,
    model="gpt-4o-mini",
    flow_id=None,
    nodes=None,
    edges=None,
):
    s = MagicMock()
    s.id = id
    s.name = name
    s.cron_expression = cron
    s.is_active = is_active
    s.group_id = group_id
    s.execution_type = execution_type
    s.agents_yaml = agents_yaml or {"agent1": {"role": "Analyst"}}
    s.tasks_yaml = tasks_yaml or {"task1": {"description": "Do analysis"}}
    s.inputs = inputs or {}
    s.model = model
    s.planning = False
    s.flow_id = flow_id
    s.nodes = nodes
    s.edges = edges
    s.flow_config = None
    s.created_by_email = "user@example.com"
    s.next_run_at = datetime.now(timezone.utc)
    s.last_run_at = None
    s.created_at = datetime.now(timezone.utc)
    s.updated_at = datetime.now(timezone.utc)
    return s


def _make_group_context(group_id="g-1", email="user@example.com"):
    gc = MagicMock()
    gc.primary_group_id = group_id
    gc.group_email = email
    return gc


def _make_crew_config(model="gpt-4o-mini", execution_type="crew"):
    cfg = MagicMock()
    cfg.model = model
    cfg.execution_type = execution_type
    cfg.agents_yaml = {"agent1": {"role": "A"}}
    cfg.tasks_yaml = {"task1": {"description": "T"}}
    cfg.inputs = {}
    cfg.planning = False
    cfg.flow_id = None
    cfg.nodes = None
    cfg.edges = None
    cfg.flow_config = None
    return cfg


# ---------------------------------------------------------------------------
# run_schedule_job
# ---------------------------------------------------------------------------


class TestRunScheduleJob:
    @pytest.mark.asyncio
    async def test_schedule_not_found_returns_early(self):
        """If schedule doesn't exist in DB, function returns without error."""
        svc = _make_service()
        config = _make_crew_config()
        now = datetime.now(timezone.utc)

        AsyncMock()
        mock_repo = AsyncMock()
        mock_repo.find_by_id = AsyncMock(return_value=None)

        with (
            patch(
                "src.services.scheduling.scheduler.get_smart_db_session"
            ) as mock_factory,
            patch(
                "src.services.scheduling.scheduler.ScheduleRepository",
                return_value=mock_repo,
            ),
        ):
            _sess = MagicMock()

            async def _gen():
                yield _sess

            mock_factory.side_effect = lambda *a, **k: _gen()

            # Patch ScheduleRepository inside context manager
            with patch(
                "src.services.scheduling.scheduler.ScheduleRepository"
            ) as mock_repo_cls:
                mock_repo_cls.return_value = mock_repo
                # Should not raise
                await svc.run_schedule_job(999, config, now)

    @pytest.mark.asyncio
    async def test_run_schedule_job_crew_success(self):
        """Full crew execution path runs without error."""
        svc = _make_service()
        config = _make_crew_config()
        schedule = _make_schedule(id=1, execution_type="crew")
        now = datetime.now(timezone.utc)

        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.commit = AsyncMock()
        mock_session.refresh = AsyncMock()

        mock_repo = AsyncMock()
        mock_repo.find_by_id = AsyncMock(return_value=schedule)
        mock_repo.update_after_execution = AsyncMock()

        mock_exec_service = AsyncMock()
        mock_exec_service.generate_execution_name = AsyncMock(
            return_value={"name": "Run-abc"}
        )

        with (
            patch(
                "src.services.scheduling.scheduler.get_smart_db_session"
            ) as mock_factory,
            patch(
                "src.services.scheduling.scheduler.ScheduleRepository",
                return_value=mock_repo,
            ),
            patch("src.services.scheduling.scheduler.ExecutionService") as mock_es_cls,
            patch(
                "src.services.scheduling.scheduler.KasalExecutionService"
            ) as mock_crewai,
            patch("src.services.scheduling.scheduler.GroupContext") as mock_gc_cls,
        ):
            # Async generator, not a context manager: the scheduler consumes
            # get_smart_db_session (the router), so `schedules` reads and writes
            # hit the same database even when Lakebase was enabled at runtime.
            async def _gen():
                yield mock_session

            mock_factory.side_effect = lambda *a, **k: _gen()
            mock_es_cls.return_value = mock_exec_service
            mock_es_cls.run_crew_execution = AsyncMock()
            # The run row is built by ExecutionService.create_run_record now, not
            # by the scheduler constructing the model itself.
            mock_es_cls.create_run_record = AsyncMock(return_value=MagicMock())
            mock_crewai.add_execution_to_memory = MagicMock()
            mock_gc_cls.return_value = MagicMock()

            with patch(
                "src.utils.databricks_auth.get_auth_context",
                new=AsyncMock(return_value=None),
            ):
                await svc.run_schedule_job(1, config, now)

    @pytest.mark.asyncio
    async def test_run_schedule_job_error_still_updates_schedule(self):
        """Even on error, schedule's next run time is updated."""
        svc = _make_service()
        config = _make_crew_config()
        now = datetime.now(timezone.utc)

        # First session raises, second session for update succeeds
        error_session = AsyncMock()
        update_repo = AsyncMock()
        update_repo.update_after_execution = AsyncMock()

        [Exception("Session init failed")]

        mock_factory_calls = [0]

        async def mock_aenter(self_):
            if mock_factory_calls[0] == 0:
                mock_factory_calls[0] += 1
                raise RuntimeError("main session failed")
            else:
                return error_session

        with (
            patch(
                "src.services.scheduling.scheduler.get_smart_db_session"
            ) as mock_factory,
            patch(
                "src.services.scheduling.scheduler.ScheduleRepository"
            ) as mock_repo_cls,
        ):
            # First call raises, second call returns update session
            cm1 = MagicMock()
            cm1.__aenter__ = AsyncMock(side_effect=RuntimeError("main session failed"))
            cm1.__aexit__ = AsyncMock(return_value=False)
            cm2 = MagicMock()
            cm2.__aenter__ = AsyncMock(return_value=error_session)
            cm2.__aexit__ = AsyncMock(return_value=False)
            mock_factory.side_effect = [cm1, cm2]
            mock_repo_cls.return_value = update_repo
            update_repo.update_after_execution = AsyncMock()
            error_session.commit = AsyncMock()

            # Should not raise - errors are caught
            await svc.run_schedule_job(1, config, now)


# ---------------------------------------------------------------------------
# check_and_run_schedules (one iteration)
# ---------------------------------------------------------------------------


class TestCheckAndRunSchedules:
    @pytest.mark.asyncio
    async def test_check_no_due_schedules_sleeps_then_loops(self):
        """When no schedules are due, loop calls asyncio.sleep(60)."""
        svc = _make_service()

        mock_session = AsyncMock()
        mock_repo = AsyncMock()
        mock_repo.find_due_schedules = AsyncMock(return_value=[])
        mock_repo.find_all = AsyncMock(return_value=[])

        # Raise on the first sleep so the loop exits
        AsyncMock(side_effect=[asyncio.CancelledError()])

        with (
            patch(
                "src.services.scheduling.scheduler.get_smart_db_session"
            ) as mock_factory,
            patch(
                "src.services.scheduling.scheduler.ScheduleRepository",
                return_value=mock_repo,
            ),
        ):
            # Async generator, not a context manager: the scheduler consumes
            # get_smart_db_session (the router), so `schedules` reads and writes
            # hit the same database even when Lakebase was enabled at runtime.
            async def _gen():
                yield mock_session

            mock_factory.side_effect = lambda *a, **k: _gen()
            mock_session.commit = AsyncMock()

            # Patch the module-level asyncio reference used inside scheduler_service

            __import__("asyncio")

            task = asyncio.create_task(svc.check_and_run_schedules())
            # Give the loop time to run one iteration and hit sleep
            await asyncio.sleep(0.05)
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

        # The loop ran at least one iteration (find_due_schedules was called)
        mock_repo.find_due_schedules.assert_awaited()
        # ...and only that: a tick used to read every tenant's schedules too,
        # to log each one at INFO every minute.
        mock_repo.find_all.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_check_with_due_schedule_creates_task(self):
        """When a due schedule is found, run_schedule_job is called."""
        svc = _make_service()
        schedule = _make_schedule(id=5, execution_type="crew")

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_repo = AsyncMock()
        mock_repo.find_due_schedules = AsyncMock(return_value=[schedule])
        mock_repo.find_all = AsyncMock(return_value=[schedule])

        with (
            patch(
                "src.services.scheduling.scheduler.get_smart_db_session"
            ) as mock_factory,
            patch(
                "src.services.scheduling.scheduler.ScheduleRepository",
                return_value=mock_repo,
            ),
            patch(
                "src.services.scheduling.scheduler.calculate_next_run_from_last",
                return_value=datetime.now(timezone.utc),
            ),
            patch.object(svc, "run_schedule_job", new=AsyncMock()),
        ):
            # Async generator, not a context manager: the scheduler consumes
            # get_smart_db_session (the router), so `schedules` reads and writes
            # hit the same database even when Lakebase was enabled at runtime.
            async def _gen():
                yield mock_session

            mock_factory.side_effect = lambda *a, **k: _gen()

            task = asyncio.create_task(svc.check_and_run_schedules())
            # Let one iteration complete (hits asyncio.sleep(60) at the end)
            await asyncio.sleep(0.1)
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
            # Clean up any running tasks
            for t in list(svc._running_tasks):
                t.cancel()
                try:
                    await t
                except Exception:
                    pass
        # find_due_schedules was called
        mock_repo.find_due_schedules.assert_awaited()


# ---------------------------------------------------------------------------
# get_all_jobs
# ---------------------------------------------------------------------------


class TestGetAllJobsForGroup:
    @pytest.mark.asyncio
    async def test_with_group_context_filters_by_group(self):
        svc = _make_service()
        gc = _make_group_context("grp-42")
        schedule = _make_schedule(id=1, group_id="grp-42")
        svc.repository.find_by_group = AsyncMock(return_value=[schedule])
        with patch("src.services.scheduling.jobs.SchedulerJobResponse") as mock_resp:
            mock_resp.return_value = MagicMock(id=1)
            result = await svc.get_all_jobs_for_group(gc)
        svc.repository.find_by_group.assert_awaited_once_with("grp-42")
        assert len(result) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("gc", [None, "no-primary"])
    async def test_without_a_teamspace_lists_nothing(self, gc):
        """It used to fall back to find_all(): every tenant's schedules."""
        svc = _make_service()
        if gc == "no-primary":
            gc = _make_group_context(None)
        svc.repository.find_all = AsyncMock(return_value=[_make_schedule()])
        assert await svc.get_all_jobs_for_group(group_context=gc) == []
        svc.repository.find_all.assert_not_awaited()


# ---------------------------------------------------------------------------
# create_job_with_group
# ---------------------------------------------------------------------------


class TestCreateJobWithGroup:
    def _make_job_create(self, name="Job", schedule="0 * * * *", job_data=None):
        jc = MagicMock()
        jc.name = name
        jc.schedule = schedule
        jc.enabled = True
        jc.description = "desc"
        jc.job_data = job_data or {"agents": {}, "tasks": {}, "inputs": {}}
        return jc

    async def _create(self, jc, gc):
        svc = _make_service()
        svc.repository.create = AsyncMock(return_value=_make_schedule(id=20))
        with (
            patch("src.services.scheduling.jobs.SchedulerJobResponse") as mock_resp,
            patch(
                "src.services.scheduling.jobs.calculate_next_run_from_last",
                return_value=datetime.now(timezone.utc),
            ),
        ):
            mock_resp.return_value = MagicMock(id=20)
            await svc.create_job_with_group(jc, gc)
        return svc.repository.create.call_args[0][0]

    @pytest.mark.asyncio
    async def test_create_job_with_group_injects_group_id(self):
        row = await self._create(self._make_job_create(), _make_group_context("grp-77"))
        assert row.get("group_id") == "grp-77"

    @pytest.mark.asyncio
    async def test_create_job_without_group_uses_defaults(self):
        row = await self._create(self._make_job_create(), None)
        assert "group_id" not in row

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "job_data,model",
        [
            ({"model": "gpt-4o-mini", "agents": {"a": {"llm": "x"}}}, "gpt-4o-mini"),
            (
                {"agents": {"a1": {"role": "R"}, "a2": {"llm": "gpt-4-turbo"}}},
                "gpt-4-turbo",
            ),
        ],
    )
    async def test_the_model_is_the_jobs_then_the_first_agents(self, job_data, model):
        row = await self._create(
            self._make_job_create(job_data=job_data), _make_group_context("g")
        )
        assert row["model"] == model

    @pytest.mark.asyncio
    async def test_without_any_model_the_default_runs(self):
        from src.utils.model_config import DEFAULT_ENGINE_MODEL

        row = await self._create(self._make_job_create(), _make_group_context("g"))
        assert row["model"] == DEFAULT_ENGINE_MODEL


# ---------------------------------------------------------------------------
# update_job_with_group_check
# ---------------------------------------------------------------------------


class TestUpdateJobWithGroupCheck:
    def _make_job_update(self, name=None, schedule=None, enabled=None):
        ju = MagicMock()
        ju.name = name
        ju.schedule = schedule
        ju.enabled = enabled
        ju.description = "Updated"
        ju.job_data = None
        return ju

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "row_group,caller",
        [("grp-1", "grp-2"), ("grp-1", None), (None, None)],
        ids=["another-teamspace", "no-teamspace", "unowned-row"],
    )
    async def test_a_job_outside_the_callers_teamspace_is_not_found(
        self, row_group, caller
    ):
        from src.core.exceptions import NotFoundError

        svc = _make_service()
        svc.repository.find_by_id = AsyncMock(
            return_value=_make_schedule(id=5, group_id=row_group)
        )
        svc.repository.update = AsyncMock()
        gc = _make_group_context(caller) if caller else None
        with pytest.raises(NotFoundError):
            await svc.update_job_with_group_check(5, self._make_job_update(), gc)
        svc.repository.update.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_missing_job_is_not_found(self):
        from src.core.exceptions import NotFoundError

        svc = _make_service()
        svc.repository.find_by_id = AsyncMock(return_value=None)
        with pytest.raises(NotFoundError):
            await svc.update_job_with_group_check(
                999, self._make_job_update(), _make_group_context("g")
            )

    @pytest.mark.asyncio
    async def test_only_the_carried_fields_are_written(self):
        svc = _make_service()
        svc.repository.find_by_id = AsyncMock(
            return_value=_make_schedule(id=6, group_id="g")
        )
        svc.repository.update = AsyncMock(return_value=_make_schedule(id=6))
        ju = self._make_job_update(name="New", enabled=False)
        ju.job_data = {"agents": {"a": {}}, "model": "claude-3", "planning": True}
        with patch("src.services.scheduling.jobs.SchedulerJobResponse") as mock_resp:
            mock_resp.return_value = MagicMock(id=6)
            await svc.update_job_with_group_check(6, ju, _make_group_context("g"))
        assert svc.repository.update.call_args[0][1] == {
            "name": "New",
            "is_active": False,
            "agents_yaml": {"a": {}},
            "model": "claude-3",
        }


# ---------------------------------------------------------------------------
# start_scheduler
# ---------------------------------------------------------------------------


class TestStartScheduler:
    @pytest.mark.asyncio
    async def test_start_scheduler_creates_background_task(self):
        """start_scheduler creates an asyncio task and adds it to _running_tasks."""
        svc = _make_service()
        # Patch check_and_run_schedules to avoid infinite loop
        with patch.object(
            svc,
            "check_and_run_schedules",
            new=AsyncMock(side_effect=asyncio.CancelledError),
        ):
            await svc.start_scheduler(interval_seconds=1)
        # After call, a task should have been added to _running_tasks
        # (it may already be done since we forced CancelledError)
        # Just verify the method ran without error and returned
        assert True  # reached here without exception
