"""ExecutionService.create_execution: launching a run, its branches and the deferred run name."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import BadRequestError, KasalError
from src.schemas.execution import ExecutionStatus
from src.services.execution.service import ExecutionService
from src.services.flow_builder.flow_service import FlowService

from .support import make_group_context, make_service


class TestCreateExecution:
    """Tests for create_execution - the large orchestration method."""

    @pytest.fixture(autouse=True)
    def _stub_deferred_rename(self):
        """The LLM rename is fire-and-forget (perf: off the critical path);
        stub it so unit tests never schedule real template/LLM work."""
        with patch.object(
            ExecutionService, "_generate_run_name_async", new=AsyncMock()
        ) as m:
            yield m

    def _make_cfg(self, execution_type="crew", **kw):
        """Build a minimal CrewConfig-like object for create_execution."""
        cfg = MagicMock()
        cfg.execution_type = execution_type
        cfg.model = kw.get("model", "gpt-4")
        cfg.agents_yaml = kw.get("agents_yaml", {"a1": {"role": "researcher"}})
        cfg.tasks_yaml = kw.get("tasks_yaml", {"t1": {"description": "task"}})
        cfg.inputs = kw.get("inputs", {})
        cfg.planning = kw.get("planning", False)
        cfg.reasoning = kw.get("reasoning", False)
        cfg.schema_detection_enabled = kw.get("schema_detection_enabled", False)
        cfg.flow_id = kw.get("flow_id")
        cfg.nodes = kw.get("nodes")
        cfg.edges = kw.get("edges")
        cfg.flow_config = kw.get("flow_config")
        return cfg

    @pytest.mark.asyncio
    async def test_create_crew_execution_with_background_tasks(self):
        svc = make_service()
        cfg = self._make_cfg()

        name_resp = SimpleNamespace(name="Test Run")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        background_tasks = MagicMock()
        background_tasks.add_task = MagicMock()

        with patch(
            "src.services.execution.status.ExecutionStatusService.create_execution",
            new=AsyncMock(return_value=True),
        ):
            result = await svc.create_execution(cfg, background_tasks=background_tasks)

        assert result["execution_id"] is not None
        assert result["status"] == ExecutionStatus.RUNNING.value
        # run_name is the instant placeholder (first task description words);
        # the LLM name arrives later via the deferred rename task.
        assert result["run_name"] == "task"
        background_tasks.add_task.assert_called_once()
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    @patch.object(FlowService, "get_flow_for_execution", AsyncMock())
    async def test_create_flow_execution_no_background_tasks(self):
        svc = make_service()
        cfg = self._make_cfg(execution_type="flow", flow_id=str(uuid.uuid4()))

        name_resp = SimpleNamespace(name="Flow Run")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("asyncio.create_task") as mock_task,
        ):
            mock_task.return_value = MagicMock()
            result = await svc.create_execution(cfg, background_tasks=None)

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_create_execution_raises_when_db_create_fails(self):
        svc = make_service()
        cfg = self._make_cfg()

        name_resp = SimpleNamespace(name="Fail Run")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=False),
            ),
            pytest.raises(KasalError),
        ):
            await svc.create_execution(cfg)
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_create_execution_flow_with_nodes(self):
        svc = make_service()
        cfg = self._make_cfg(
            execution_type="flow",
            nodes=[{"id": "n1", "type": "crewnode", "data": {}}],
            edges=[],
        )

        name_resp = SimpleNamespace(name="Node Flow")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            result = await svc.create_execution(cfg, background_tasks=None)

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    @patch.object(FlowService, "get_flow_for_execution", AsyncMock())
    async def test_create_execution_flow_type_logger_selection(self):
        """Test that flow execution type selects flow logger."""
        svc = make_service()
        cfg = self._make_cfg(execution_type="flow", flow_id=str(uuid.uuid4()))

        name_resp = SimpleNamespace(name="Flow Logger Test")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            result = await svc.create_execution(cfg, background_tasks=None)

        assert result["run_name"] == "task"  # placeholder; LLM rename is deferred
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_create_execution_with_group_context(self):
        svc = make_service()
        cfg = self._make_cfg()
        gc = make_group_context()
        # Add access_token to test OBO path
        gc.access_token = "bearer-token"

        name_resp = SimpleNamespace(name="Group Exec")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("src.utils.user_context.UserContext"),
        ):
            background_tasks = MagicMock()
            background_tasks.add_task = MagicMock()
            result = await svc.create_execution(
                cfg, background_tasks=background_tasks, group_context=gc
            )

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_create_execution_agents_with_knowledge_sources(self):
        """Test the knowledge_sources logging path."""
        svc = make_service()
        cfg = self._make_cfg(
            agents_yaml={
                "a1": {
                    "role": "researcher",
                    "knowledge_sources": [{"type": "pdf", "path": "/path/doc.pdf"}],
                }
            }
        )

        name_resp = SimpleNamespace(name="KS Exec")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with patch(
            "src.services.execution.status.ExecutionStatusService.create_execution",
            new=AsyncMock(return_value=True),
        ):
            background_tasks = MagicMock()
            background_tasks.add_task = MagicMock()
            result = await svc.create_execution(cfg, background_tasks=background_tasks)

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    @patch.object(FlowService, "get_flow_for_execution", AsyncMock())
    async def test_create_execution_flow_with_flow_config(self):
        svc = make_service()
        fid = str(uuid.uuid4())
        cfg = self._make_cfg(
            execution_type="flow",
            flow_id=fid,
            flow_config={"startingPoints": [], "listeners": []},
        )
        cfg.flow_config = {"startingPoints": [], "listeners": []}

        name_resp = SimpleNamespace(name="FC Exec")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            result = await svc.create_execution(cfg, background_tasks=None)

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()


class TestDeferredRunNameGeneration:
    """Perf regression (W1.2): the naming LLM call must be OFF the critical
    path — create_execution starts the run under an instant placeholder and a
    fire-and-forget task renames it when the LLM returns."""

    def _make_cfg(self, **kw):
        cfg = MagicMock()
        cfg.execution_type = "crew"
        cfg.model = kw.get("model", "gpt-4")
        cfg.agents_yaml = kw.get("agents_yaml", {"a1": {"role": "researcher"}})
        cfg.tasks_yaml = kw.get("tasks_yaml", {"t1": {"description": "task"}})
        cfg.inputs = {}
        cfg.planning = False
        cfg.reasoning = False
        cfg.schema_detection_enabled = False
        cfg.flow_id = None
        cfg.nodes = None
        cfg.edges = None
        cfg.flow_config = None
        return cfg

    @pytest.mark.asyncio
    async def test_create_execution_never_awaits_the_naming_llm(self):
        svc = make_service()
        cfg = self._make_cfg(
            tasks_yaml={"t1": {"name": "Analyze quarterly sales data"}}
        )
        svc.execution_name_service.generate_execution_name = AsyncMock()

        background_tasks = MagicMock()
        background_tasks.add_task = MagicMock()

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch.object(
                ExecutionService, "_generate_run_name_async", new=AsyncMock()
            ) as rename,
        ):
            result = await svc.create_execution(cfg, background_tasks=background_tasks)

        # The inline LLM naming roundtrip (1-10+s on reasoning models) is gone...
        svc.execution_name_service.generate_execution_name.assert_not_awaited()
        # ...the run starts under the deterministic placeholder...
        assert result["run_name"] == "Analyze quarterly sales data"
        # ...and the rename was scheduled off the critical path.
        rename.assert_called_once()
        ExecutionService.executions.clear()

    def test_placeholder_prefers_first_task_name(self):
        name = ExecutionService._derive_placeholder_run_name(
            {"a1": {"role": "Researcher"}},
            {"t1": {"name": "Summarize customer feedback themes for Q3"}},
        )
        assert name == "Summarize customer feedback themes"  # first 4 words

    def test_placeholder_uses_task_description_when_no_name(self):
        name = ExecutionService._derive_placeholder_run_name(
            {}, {"t1": {"description": "Research the latest AI news today"}}
        )
        assert name == "Research the latest AI"

    def test_placeholder_falls_back_to_agent_role(self):
        name = ExecutionService._derive_placeholder_run_name(
            {"a1": {"role": "Data Analyst"}}, {}
        )
        assert name == "Data Analyst Run"

    def test_placeholder_timestamp_fallback_when_empty(self):
        name = ExecutionService._derive_placeholder_run_name({}, {})
        assert name.startswith("Execution-")

    @pytest.mark.asyncio
    async def test_deferred_rename_applies_llm_name_to_db_and_memory(self):
        ExecutionService.executions["job-rn"] = {
            "run_name": "placeholder",
            "status": "RUNNING",
        }
        mock_name_service = MagicMock()
        mock_name_service.generate_execution_name = AsyncMock(
            return_value=SimpleNamespace(name="Sales Analysis Crew")
        )

        with (
            patch("src.services.execution.run_worker.ExecutionNameService") as name_cls,
            patch(
                "src.services.execution.status.ExecutionStatusService.update_run_name",
                new=AsyncMock(return_value=True),
            ) as update_name,
        ):
            name_cls.create.return_value = mock_name_service
            await ExecutionService._generate_run_name_async(
                execution_id="job-rn",
                agents_yaml={"a1": {"role": "analyst"}},
                tasks_yaml={"t1": {"description": "analyze"}},
                model="gpt-4",
            )

        update_name.assert_awaited_once_with("job-rn", "Sales Analysis Crew")
        assert (
            ExecutionService.executions["job-rn"]["run_name"] == "Sales Analysis Crew"
        )
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_deferred_rename_failure_is_swallowed_and_keeps_placeholder(self):
        ExecutionService.executions["job-fail"] = {"run_name": "placeholder"}

        with patch(
            "src.services.execution.run_worker.ExecutionNameService"
        ) as name_cls:
            name_cls.create.side_effect = RuntimeError("LLM unavailable")
            # Must not raise — the placeholder simply remains.
            await ExecutionService._generate_run_name_async(
                execution_id="job-fail", agents_yaml={}, tasks_yaml={}, model="gpt-4"
            )

        assert ExecutionService.executions["job-fail"]["run_name"] == "placeholder"
        ExecutionService.executions.clear()


class TestCreateExecutionBranches:
    _make_cfg = TestCreateExecution._make_cfg
    _stub_deferred_rename = TestCreateExecution._stub_deferred_rename

    @pytest.mark.asyncio
    @patch.object(FlowService, "get_flow_for_execution", AsyncMock())
    async def test_flow_id_from_inputs_dict(self):
        """Cover line 910-912: flow_id extracted from inputs dict."""
        svc = make_service()
        fid = str(uuid.uuid4())
        cfg = self._make_cfg(execution_type="flow")
        cfg.flow_id = None  # Not in direct attribute
        cfg.inputs = {"flow_id": fid}  # In inputs dict

        name_resp = SimpleNamespace(name="From Inputs")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            result = await svc.create_execution(cfg, background_tasks=None)

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_flow_without_flow_id_and_no_nodes_raises(self):
        """Cover lines 928-949: flow with no flow_id and no nodes/edges."""
        svc = make_service()
        cfg = self._make_cfg(execution_type="flow")
        cfg.flow_id = None
        cfg.inputs = {}
        cfg.nodes = None
        cfg.edges = None

        name_resp = SimpleNamespace(name="No Flow")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        # Mock the local db import to return None (no recent flow)
        mock_db = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = None
        mock_db.execute = AsyncMock(return_value=mock_result)
        mock_db.__aenter__ = AsyncMock(return_value=mock_db)
        mock_db.__aexit__ = AsyncMock(return_value=None)

        with (
            patch("src.db.session.routed_scoped_session", return_value=mock_db),
            pytest.raises(KasalError),
        ):
            await svc.create_execution(cfg)
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_background_task_runs_and_handles_error(self):
        """Cover lines 1047-1073: background task inner function error path."""
        svc = make_service()
        cfg = self._make_cfg()

        name_resp = SimpleNamespace(name="BG Task Error")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        # We'll actually run the task by calling add_task's argument
        task_fn = None

        class MockBackgroundTasks:
            def add_task(self, fn):
                nonlocal task_fn
                task_fn = fn

        bg = MockBackgroundTasks()

        with patch(
            "src.services.execution.status.ExecutionStatusService.create_execution",
            new=AsyncMock(return_value=True),
        ):
            await svc.create_execution(cfg, background_tasks=bg)

        # Now actually call the task function to exercise lines 1047-1073
        if task_fn:
            with (
                patch.object(
                    ExecutionService,
                    "run_crew_execution",
                    new=AsyncMock(side_effect=RuntimeError("task failed")),
                ),
                patch(
                    "src.services.execution.status.ExecutionStatusService.update_status",
                    new=AsyncMock(return_value=True),
                ),
            ):
                await task_fn()

        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_background_task_error_with_status_update_fail(self):
        """Cover line 1072: status update fails in background task."""
        svc = make_service()
        cfg = self._make_cfg()

        name_resp = SimpleNamespace(name="BG Status Fail")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        task_fn = None

        class MockBG:
            def add_task(self, fn):
                nonlocal task_fn
                task_fn = fn

        bg = MockBG()

        with patch(
            "src.services.execution.status.ExecutionStatusService.create_execution",
            new=AsyncMock(return_value=True),
        ):
            await svc.create_execution(cfg, background_tasks=bg)

        if task_fn:
            with (
                patch.object(
                    ExecutionService,
                    "run_crew_execution",
                    new=AsyncMock(side_effect=RuntimeError("task failed")),
                ),
                patch(
                    "src.services.execution.status.ExecutionStatusService.update_status",
                    new=AsyncMock(side_effect=Exception("status update failed too")),
                ),
            ):
                await task_fn()  # Should not raise even with double failure

        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    @patch.object(FlowService, "get_flow_for_execution", AsyncMock())
    async def test_flow_execution_with_no_nodes_but_has_flow_id(self):
        """Cover line 971: no nodes but flow_id is present."""
        svc = make_service()
        fid = str(uuid.uuid4())
        cfg = self._make_cfg(execution_type="flow", flow_id=fid)
        cfg.nodes = None  # No nodes - should log info about loading from db
        cfg.edges = []

        name_resp = SimpleNamespace(name="No Nodes Flow")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            result = await svc.create_execution(cfg, background_tasks=None)

        assert result["execution_id"] is not None
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_empty_agents_tasks_from_non_dict(self):
        """Non-dict agents_yaml/tasks_yaml read as empty: a crew with none is a 400."""
        svc = make_service()
        cfg = self._make_cfg()
        cfg.agents_yaml = "not a dict"  # Not a dict - should become {}
        cfg.tasks_yaml = None  # Not a dict - should become {}
        background_tasks = MagicMock()
        with (
            patch(
                "src.services.execution.status.ExecutionStatusService.create_execution",
                new=AsyncMock(return_value=True),
            ) as create_row,
            pytest.raises(BadRequestError),
        ):
            await svc.create_execution(cfg, background_tasks=background_tasks)
        create_row.assert_not_awaited()
