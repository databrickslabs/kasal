"""FlowRunnerService entry points: run_flow dispatch (ids, access, resume, HITL pause) and run_flow_execution results."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import KasalError
from src.schemas.flow_execution import FlowExecutionStatus
from src.services.flow_builder.flow_runner_service import FlowRunnerService

from .support import (
    make_execution,
    make_safe_session_patch,
    make_service,
    make_smart_session_patch,
)


class TestRunFlow:
    """Tests for run_flow covering uncovered branches."""

    def _service_with_mocks(self):
        svc = make_service()
        svc.flow_execution_service.create_execution = AsyncMock(
            return_value=make_execution(1)
        )
        svc.flow_execution_service.update_execution_status = AsyncMock()
        svc.flow_repo.get = AsyncMock(return_value=None)
        return svc

    @pytest.mark.asyncio
    async def test_run_flow_invalid_uuid_string(self):
        svc = self._service_with_mocks()
        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(flow_id="not-valid-uuid", job_id="job-1")
        assert exc_info.value.status_code == 400

    @pytest.mark.asyncio
    async def test_run_flow_flow_id_from_config(self):
        """flow_id is None but config has flow_id – should extract UUID."""
        svc = self._service_with_mocks()
        fid = uuid.uuid4()
        svc.flow_repo.get = AsyncMock(return_value=None)

        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(
                flow_id=None,
                job_id="job-2",
                config={"flow_id": str(fid), "group_id": "g"},
            )
        # 404 because the flow wasn't found
        assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_run_flow_invalid_flow_id_in_config(self):
        """flow_id in config is invalid UUID – should be ignored (warning logged)."""
        svc = self._service_with_mocks()
        # No valid nodes and no valid flow_id → 400
        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(
                flow_id=None,
                job_id="job-3",
                config={"flow_id": "bad-uuid", "group_id": "g"},
            )
        assert exc_info.value.status_code == 400

    @pytest.mark.asyncio
    async def test_run_flow_no_nodes_flow_not_found(self):
        svc = self._service_with_mocks()
        svc.flow_repo.get = AsyncMock(return_value=None)
        fid = uuid.uuid4()
        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(flow_id=fid, job_id="job-4", config={})
        assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_run_flow_access_denied_by_group(self):
        svc = self._service_with_mocks()
        flow = MagicMock()
        flow.group_id = "group-B"
        flow.nodes = [{"id": "n1"}]
        flow.edges = []
        flow.flow_config = {}
        svc.flow_repo.get = AsyncMock(return_value=flow)

        group_ctx = MagicMock()
        group_ctx.group_ids = ["group-A"]

        fid = uuid.uuid4()
        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(
                flow_id=fid,
                job_id="job-5",
                config={"group_context": group_ctx, "group_id": "group-A"},
            )
        assert exc_info.value.status_code == 403

    @pytest.mark.asyncio
    async def test_run_flow_no_nodes_db_error(self):
        svc = self._service_with_mocks()
        svc.flow_repo.get = AsyncMock(side_effect=RuntimeError("db error"))
        fid = uuid.uuid4()
        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(flow_id=fid, job_id="job-6", config={})
        assert exc_info.value.status_code == 500

    @pytest.mark.asyncio
    async def test_run_flow_resume_execution_not_found(self):
        """resume_from_execution_id set but record not found → 404."""
        svc = self._service_with_mocks()
        svc.db.commit = AsyncMock()

        with patch("src.services.execution.run_records.RunRecordService") as MockRepo:
            repo_instance = MagicMock()
            # resume_from_execution_id is resolved by job_id first, then int PK fallback.
            repo_instance.get_run_by_job_id = AsyncMock(return_value=None)
            repo_instance.get_run_by_id = AsyncMock(return_value=None)
            MockRepo.return_value = repo_instance

            uuid.uuid4()
            with pytest.raises(KasalError) as exc_info:
                await svc.run_flow(
                    flow_id=None,
                    job_id="job-7",
                    config={
                        "nodes": [{"id": "n1"}],
                        "edges": [],
                        "resume_from_execution_id": 115,
                    },
                )
            assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_run_flow_resume_by_uuid_job_id(self):
        """resume_from_execution_id as a UUID job_id (HITL path) resolves by job_id, not int()."""
        svc = self._service_with_mocks()
        svc.db.commit = AsyncMock()

        with patch("src.services.execution.run_records.RunRecordService") as MockRepo:
            repo_instance = MagicMock()
            existing = MagicMock()
            existing.id = 42
            existing.group_id = "g"
            job_uuid = "e089f9fd-d6ea-4565-96ee-f039d5925992"

            # Only the SOURCE has a record; this job_id has none, which is what
            # puts the call on the legacy in-place path.
            async def by_job_id(value, group_ids=None):
                return existing if value == job_uuid else None

            repo_instance.get_run_by_job_id = AsyncMock(side_effect=by_job_id)
            repo_instance.get_run_by_id = AsyncMock(return_value=None)
            MockRepo.return_value = repo_instance
            svc._run_dynamic_flow = AsyncMock(
                return_value={"success": True, "result": "ok"}
            )

            result = await svc.run_flow(
                flow_id=None,
                job_id="job-8",
                config={
                    "nodes": [{"id": "n1"}],
                    "edges": [],
                    "resume_from_execution_id": job_uuid,
                    "group_id": "g",
                },
            )

            # Looked up by job_id (UUID), and int() fallback never attempted.
            # Two lookups now: this job_id (no record -> legacy path), then
            # the source by job_id.
            assert repo_instance.get_run_by_job_id.await_count == 2
            assert (
                repo_instance.get_run_by_job_id.await_args_list[0].args[0] == job_uuid
            )
            assert repo_instance.get_run_by_job_id.await_args_list[0].kwargs == {
                "group_ids": ["g"]
            }
            repo_instance.get_run_by_id.assert_not_awaited()
            assert result["status"] == FlowExecutionStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_run_flow_hitl_pause_result_returned(self):
        """When flow result has hitl_paused=True, it must be returned as-is."""
        svc = self._service_with_mocks()
        hitl_result = {
            "success": True,
            "hitl_paused": True,
            "approval_id": "approval-1",
            "gate_node_id": "gate-node",
        }

        with patch.object(
            svc, "_run_dynamic_flow", new=AsyncMock(return_value=hitl_result)
        ):
            result = await svc.run_flow(
                flow_id=None,
                job_id="job-8",
                config={"nodes": [{"id": "n1"}], "edges": []},
            )
        assert result["hitl_paused"] is True
        assert result["approval_id"] == "approval-1"

    @pytest.mark.asyncio
    async def test_run_flow_success_with_flow_uuid(self):
        """Successful run with flow_uuid included in return dict."""
        svc = self._service_with_mocks()
        flow_result = {
            "success": True,
            "result": {"data": "ok"},
            "flow_uuid": "uuid-xyz",
        }

        with patch.object(
            svc, "_run_dynamic_flow", new=AsyncMock(return_value=flow_result)
        ):
            result = await svc.run_flow(
                flow_id=None,
                job_id="job-9",
                config={"nodes": [{"id": "n1"}], "edges": []},
            )
        assert result["status"] == FlowExecutionStatus.COMPLETED
        assert result["flow_uuid"] == "uuid-xyz"

    @pytest.mark.asyncio
    async def test_run_flow_failed_result(self):
        """When flow returns success=False, status should be FAILED."""
        svc = self._service_with_mocks()
        flow_result = {"success": False, "error": "Something broke"}

        with patch.object(
            svc, "_run_dynamic_flow", new=AsyncMock(return_value=flow_result)
        ):
            result = await svc.run_flow(
                flow_id=None,
                job_id="job-10",
                config={"nodes": [{"id": "n1"}], "edges": []},
            )
        assert result["status"] == FlowExecutionStatus.FAILED
        assert "Something broke" in result["error"]

    @pytest.mark.asyncio
    async def test_run_flow_none_result(self):
        """When flow returns None, error message is set."""
        svc = self._service_with_mocks()
        with patch.object(svc, "_run_dynamic_flow", new=AsyncMock(return_value=None)):
            result = await svc.run_flow(
                flow_id=None,
                job_id="job-11",
                config={"nodes": [{"id": "n1"}], "edges": []},
            )
        assert result["status"] == FlowExecutionStatus.FAILED

    @pytest.mark.asyncio
    async def test_run_flow_existing_flow_dispatched(self):
        """flow_id present → _run_flow_execution should be called."""
        svc = self._service_with_mocks()
        flow_result = {"success": True, "result": "done"}

        with patch.object(
            svc, "_run_flow_execution", new=AsyncMock(return_value=flow_result)
        ):
            fid = uuid.uuid4()
            result = await svc.run_flow(
                flow_id=fid,
                job_id="job-12",
                config={"nodes": [{"id": "n1"}], "edges": []},
            )
        assert result["status"] == FlowExecutionStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_run_flow_unexpected_exception_raises_http500(self):
        svc = self._service_with_mocks()
        svc.flow_execution_service.create_execution = AsyncMock(
            side_effect=RuntimeError("boom")
        )
        with pytest.raises(KasalError) as exc_info:
            await svc.run_flow(
                flow_id=None,
                job_id="job-13",
                config={"nodes": [{"id": "n1"}], "edges": []},
            )
        assert exc_info.value.status_code == 500

    @pytest.mark.asyncio
    async def test_run_flow_checkpoint_resume_never_touches_the_source(self):
        """A checkpoint resume runs under its OWN record.

        It creates a new execution before handing over, so the run it was
        resumed FROM must be left alone. Flipping the source back to RUNNING
        left the finished run stuck at "running" and showed two live jobs for
        one resume.
        """
        svc = self._service_with_mocks()
        svc.db.commit = AsyncMock()

        with patch("src.services.execution.run_records.RunRecordService") as MockRepo:
            repo_instance = MagicMock()

            own = MagicMock()
            own.id = 99
            own.group_id = "g"
            own.status = "RUNNING"
            source = MagicMock()
            source.id = 42
            source.group_id = "g"
            source.status = "COMPLETED"

            async def by_job_id(value, group_ids=None):
                return own if value == "new-job" else source

            repo_instance.get_run_by_job_id = AsyncMock(side_effect=by_job_id)
            repo_instance.get_run_by_id = AsyncMock(return_value=source)
            MockRepo.return_value = repo_instance

            svc._run_dynamic_flow = AsyncMock(
                return_value={"success": True, "result": "ok"}
            )

            result = await svc.run_flow(
                flow_id=None,
                job_id="new-job",
                config={
                    "nodes": [{"id": "n1"}],
                    "edges": [],
                    "resume_from_execution_id": "source-job",
                    "group_id": "g",
                },
            )

            # Ran under its own record...
            assert result["execution_id"] == 99
            assert svc._run_dynamic_flow.await_args.args[0] == 99
            # ...and the source keeps the terminal status it earned.
            assert source.status == "COMPLETED"


class TestRunFlowExecutionResultConversion:
    """Exercises the non-dict result conversion branches in _run_flow_execution."""

    def _build_patches(self, kickoff_result):
        """Return all patches needed for _run_flow_execution."""
        from contextlib import asynccontextmanager

        mock_session = MagicMock(spec=AsyncSession)

        @asynccontextmanager
        async def _safe_ctx():
            yield mock_session

        @asynccontextmanager
        async def _smart_ctx():
            yield mock_session

        patches = {
            "safe_session": (
                "src.services.flow_builder.flow_runner_service.FlowRunnerService._safe_session",
                _safe_ctx(),
            ),
            "smart_db": (
                "src.services.flow_builder.flow_runner_service._smart_db_session",
                _smart_ctx(),
            ),
        }
        return patches, mock_session, kickoff_result

    @pytest.mark.asyncio
    async def test_run_flow_execution_invalid_uuid_string(self):
        svc = make_service()
        mock_session = MagicMock(spec=AsyncSession)

        with (
            patch.object(
                FlowRunnerService,
                "_safe_session",
                new=make_safe_session_patch(mock_session),
            ),
            patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as MockFlowSvc,
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
            patch("src.services.execution.run_records.RunRecordService"),
        ):
            flow_svc_instance = MagicMock()
            flow_svc_instance.update_execution_status = AsyncMock()
            MockFlowSvc.return_value = flow_svc_instance

            result = await svc._run_flow_execution(
                execution_id=1, flow_id="not-a-uuid", job_id="job-bad-id", config={}
            )
            assert result["success"] is False
            assert "Invalid UUID" in result["error"]

    @pytest.mark.asyncio
    async def test_run_flow_execution_string_result_conversion(self):
        """Result is a plain string, should be wrapped in dict with 'content' key."""
        svc = make_service()
        kickoff_result = {
            "success": True,
            "result": "plain string output",
            "flow_uuid": None,
        }
        mock_session = MagicMock(spec=AsyncSession)

        with (
            patch.object(
                FlowRunnerService,
                "_safe_session",
                new=make_safe_session_patch(mock_session),
            ),
            patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as MockFlowSvc,
            patch(
                "src.services.flow_builder.flow_runner_service.BackendFlow"
            ) as MockBF,
            patch("src.services.flow_builder.backend_flow.BackendFlow", MockBF),
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
            patch("src.services.execution.run_records.RunRecordService"),
            patch("src.services.settings.api_keys.ApiKeysService") as MockApiSvc,
            patch(
                "src.services.flow_builder.flow_runner_service._smart_db_session",
                new=make_smart_session_patch(mock_session),
            ),
            patch.object(svc, "_emit_error_span", new=AsyncMock()),
            patch("src.services.settings.models.ModelConfigService") as MockModelSvc,
        ):
            flow_svc_instance = MagicMock()
            flow_svc_instance.update_execution_status = AsyncMock()
            MockFlowSvc.return_value = flow_svc_instance

            bf_instance = MagicMock()
            bf_instance.kickoff = AsyncMock(return_value=kickoff_result)
            bf_instance.config = {}
            MockBF.return_value = bf_instance

            MockApiSvc.get_provider_api_key = AsyncMock(return_value=None)

            model_svc_inst = MagicMock()
            model_svc_inst.get_model_config = AsyncMock(return_value=None)
            MockModelSvc.return_value = model_svc_inst

            fid = uuid.uuid4()
            result = await svc._run_flow_execution(
                execution_id=1,
                flow_id=fid,
                job_id="job-str-res",
                config={"nodes": [{"id": "n1"}]},
            )
            assert result.get("success") is True
