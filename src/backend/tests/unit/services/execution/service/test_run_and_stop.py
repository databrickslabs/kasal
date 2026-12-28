"""ExecutionService: running crews and flows, running in the background, and stopping a run."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from src.core.exceptions import BadRequestError, KasalError
from src.services.execution.service import ExecutionService

from .support import make_crew_config, make_service


class TestExecuteFlow:
    @pytest.mark.asyncio
    async def test_generates_job_id_when_not_provided(self):
        svc = make_service()
        svc.kasal_execution_service.run_flow_execution = AsyncMock(
            return_value={"job_id": "x"}
        )
        result = await svc.execute_flow(flow_id=uuid.uuid4())
        assert result == {"job_id": "x"}

    @pytest.mark.asyncio
    async def test_uses_provided_job_id(self):
        svc = make_service()
        svc.kasal_execution_service.run_flow_execution = AsyncMock(
            return_value={"ok": True}
        )
        await svc.execute_flow(job_id="my-job")
        svc.kasal_execution_service.run_flow_execution.assert_called_once()
        call_kwargs = svc.kasal_execution_service.run_flow_execution.call_args[1]
        assert call_kwargs["job_id"] == "my-job"

    @pytest.mark.asyncio
    async def test_passes_nodes_edges(self):
        svc = make_service()
        svc.kasal_execution_service.run_flow_execution = AsyncMock(return_value={})
        nodes = [{"id": "n1"}]
        edges = [{"source": "n1"}]
        await svc.execute_flow(nodes=nodes, edges=edges, job_id="j1")
        call_kwargs = svc.kasal_execution_service.run_flow_execution.call_args[1]
        assert call_kwargs["nodes"] == nodes
        assert call_kwargs["edges"] == edges

    @pytest.mark.asyncio
    async def test_reraises_kasal_error(self):
        svc = make_service()
        svc.kasal_execution_service.run_flow_execution = AsyncMock(
            side_effect=KasalError(detail="boom")
        )
        with pytest.raises(KasalError):
            await svc.execute_flow(job_id="j1")

    @pytest.mark.asyncio
    async def test_wraps_unexpected_error_in_kasal_error(self):
        svc = make_service()
        svc.kasal_execution_service.run_flow_execution = AsyncMock(
            side_effect=RuntimeError("unexpected")
        )
        with pytest.raises(KasalError, match="Unexpected error"):
            await svc.execute_flow(job_id="j1")


class TestRunCrewExecutionFlow:
    @pytest.mark.asyncio
    async def test_flow_execution_delegates(self):
        config = make_crew_config(execution_type="flow", flow_id="f-uuid")
        config.nodes = [{"id": "n1"}]
        config.edges = []

        with patch("src.services.execution.service.KasalExecutionService") as cls:
            mock_svc = AsyncMock()
            mock_svc.run_flow_execution = AsyncMock(return_value={"status": "started"})
            cls.return_value = mock_svc
            result = await ExecutionService.run_crew_execution(
                execution_id="exec-1",
                config=config,
                execution_type="flow",
            )
        assert result == {"status": "started"}

    @pytest.mark.asyncio
    async def test_flow_model_dump_fails_fallback(self):
        config = make_crew_config(execution_type="flow")
        config.flow_id = "f1"
        config.nodes = [{"id": "n1"}]
        config.edges = []
        config.flow_config = None
        config.model_dump = Mock(side_effect=Exception("dump failed"))

        with patch("src.services.execution.service.KasalExecutionService") as cls:
            mock_svc = AsyncMock()
            mock_svc.run_flow_execution = AsyncMock(return_value={"status": "ok"})
            cls.return_value = mock_svc
            result = await ExecutionService.run_crew_execution(
                execution_id="exec-2",
                config=config,
                execution_type="flow",
            )
        assert result == {"status": "ok"}

    @pytest.mark.asyncio
    async def test_crew_execution_delegates(self):
        config = make_crew_config(execution_type="crew")
        with patch("src.services.execution.service.KasalExecutionService") as cls:
            mock_svc = AsyncMock()
            mock_svc.run_crew_execution = AsyncMock(return_value={"status": "running"})
            cls.return_value = mock_svc
            result = await ExecutionService.run_crew_execution(
                execution_id="exec-3",
                config=config,
                execution_type="crew",
            )
        assert result == {"status": "running"}

    @pytest.mark.asyncio
    async def test_other_execution_type_is_refused_not_stubbed(self):
        config = make_crew_config(execution_type="custom")
        with (
            patch("src.services.execution.service.KasalExecutionService"),
            patch("src.services.execution.service.ExecutionStatusService") as ess,
        ):
            ess.update_status = AsyncMock(return_value=True)
            with pytest.raises(BadRequestError):
                await ExecutionService.run_crew_execution(
                    execution_id="exec-4",
                    config=config,
                    execution_type="custom",
                )
        assert ess.update_status.await_args.kwargs["status"] == "failed"

    @pytest.mark.asyncio
    async def test_error_updates_status_to_failed_and_reraises(self):
        config = make_crew_config(execution_type="crew")
        with patch("src.services.execution.service.KasalExecutionService") as cls:
            mock_svc = AsyncMock()
            mock_svc.run_crew_execution = AsyncMock(
                side_effect=RuntimeError("big fail")
            )
            cls.return_value = mock_svc
            with patch("src.services.execution.service.ExecutionStatusService") as ess:
                ess.update_status = AsyncMock(return_value=True)
                with pytest.raises(RuntimeError, match="big fail"):
                    await ExecutionService.run_crew_execution(
                        execution_id="exec-5",
                        config=config,
                        execution_type="crew",
                    )
                ess.update_status.assert_called_once()


class TestRunInBackground:
    @pytest.mark.asyncio
    async def test_calls_run_crew_execution(self):
        config = make_crew_config()
        with patch.object(
            ExecutionService, "run_crew_execution", new=AsyncMock(return_value=None)
        ) as mock:
            await ExecutionService._run_in_background("exec-bg", config, "crew")
            mock.assert_called_once()

    @pytest.mark.asyncio
    async def test_handles_exception_without_raising(self):
        config = make_crew_config()
        with patch.object(
            ExecutionService,
            "run_crew_execution",
            new=AsyncMock(side_effect=Exception("fail")),
        ):
            # Should not raise
            await ExecutionService._run_in_background("exec-bg2", config, "crew")


class TestRunCrewExecutionExtra:
    @pytest.mark.asyncio
    async def test_flow_config_via_manual_attr_extraction(self):
        """Cover lines 398-401: manual attr extraction when model_dump not available."""
        config = MagicMock()
        config.execution_type = "flow"
        config.flow_id = str(uuid.uuid4())
        # Make model_dump raise and don't have it attribute
        del config.model_dump
        config.nodes = [{"id": "n1"}]
        config.edges = []
        config.flow_config = None
        config.model = "gpt-4"
        config.planning = False
        config.inputs = {}
        config.resume_from_flow_uuid = None
        config.resume_from_execution_id = None
        config.resume_from_crew_sequence = None

        with patch("src.services.execution.service.KasalExecutionService") as cls:
            mock_svc = AsyncMock()
            mock_svc.run_flow_execution = AsyncMock(return_value={"status": "ok"})
            cls.return_value = mock_svc
            result = await ExecutionService.run_crew_execution(
                execution_id="exec-manual",
                config=config,
                execution_type="flow",
            )
        assert result == {"status": "ok"}


class TestStopExecution:
    """
    stop_execution uses many local imports inside try/except blocks.
    Those imports either succeed or fail silently. We test the final
    return value and error handling.
    """

    def _make_db(self, partial_result=None):
        """Make a db mock that returns a fake execution for partial_results."""
        db = AsyncMock()
        fake_exec = SimpleNamespace(result=partial_result)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = fake_exec
        db.execute = AsyncMock(return_value=mock_result)
        db.commit = AsyncMock()
        return db

    @pytest.mark.asyncio
    async def test_graceful_stop_no_db(self):
        svc = make_service()
        ExecutionService.executions["stop-exec"] = {
            "status": "RUNNING",
            "stop_requested": False,
        }
        db = self._make_db()
        result = await svc.stop_execution("stop-exec", "graceful", db=db)
        assert result["execution_id"] == "stop-exec"
        assert result["status"] == "STOPPED"
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_force_stop_with_db(self):
        svc = make_service()
        db = self._make_db(partial_result={"partial": "data"})
        result = await svc.stop_execution("stop-exec-2", "force", db=db)
        assert result["execution_id"] == "stop-exec-2"
        assert result["status"] == "STOPPED"

    @pytest.mark.asyncio
    async def test_graceful_stop_removes_from_active_executions(self):
        svc = make_service()
        ExecutionService.executions["r-exec"] = {"status": "RUNNING"}
        db = self._make_db()
        await svc.stop_execution("r-exec", "graceful", db=db)
        assert "r-exec" not in ExecutionService.executions
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_stop_execution_error_raises(self):
        svc = make_service()
        db = AsyncMock()
        # First execute call works (update to STOPPING), second raises
        call_count = 0

        async def execute_side_effect(stmt):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return MagicMock()
            elif call_count == 2:
                return MagicMock(scalar_one_or_none=MagicMock(return_value=None))
            raise Exception("db crash on final update")

        db.execute = execute_side_effect
        db.commit = AsyncMock(side_effect=Exception("commit crash"))

        with pytest.raises(Exception, match="Failed to stop execution"):
            await svc.stop_execution("exec-err", "force", db=db)
