"""FlowRunnerService._run_dynamic_flow: kickoff success, failure, HITL pause and exceptions."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.services.flow_builder.exceptions import FlowPausedForApprovalException
from src.services.flow_builder.flow_runner_service import FlowRunnerService

from .support import make_safe_session_patch, make_service, make_smart_session_patch


class TestRunDynamicFlow:
    """Tests for _run_dynamic_flow internals."""

    @pytest.mark.asyncio
    async def test_dynamic_flow_success(self):
        svc = make_service()
        kickoff_result = {
            "success": True,
            "result": {"text": "done"},
            "flow_uuid": "u1",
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
            patch("src.services.flow_builder.backend_flow.BackendFlow") as MockBF,
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
            patch("src.services.execution.run_records.RunRecordService"),
            patch("src.services.settings.api_keys.ApiKeysService") as MockApiSvc,
            patch(
                "src.services.flow_builder.flow_runner_service._smart_db_session",
                new=make_smart_session_patch(mock_session),
            ),
        ):
            flow_svc_instance = MagicMock()
            flow_svc_instance.update_execution_status = AsyncMock()
            MockFlowSvc.return_value = flow_svc_instance

            bf_instance = MagicMock()
            bf_instance.kickoff = AsyncMock(return_value=kickoff_result)
            bf_instance.config = {}
            bf_instance._flow_data = None
            MockBF.return_value = bf_instance

            MockApiSvc.get_provider_api_key = AsyncMock(return_value=None)

            with patch(
                "src.services.execution.history.ExecutionHistoryService"
            ) as MockHist:
                hist_instance = MagicMock()
                hist_instance.set_checkpoint_active = AsyncMock()
                MockHist.return_value = hist_instance

                result = await svc._run_dynamic_flow(
                    execution_id=1,
                    job_id="job-dyn",
                    config={
                        "nodes": [{"id": "n1"}],
                        "edges": [],
                        "flow_config": {"startingPoints": []},
                    },
                )

            assert result.get("success") is True

    @pytest.mark.asyncio
    async def test_dynamic_flow_kickoff_failure(self):
        svc = make_service()
        kickoff_result = {"success": False, "error": "crew failed"}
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
            patch("src.services.flow_builder.backend_flow.BackendFlow") as MockBF,
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
            patch("src.services.execution.run_records.RunRecordService"),
            patch("src.services.settings.api_keys.ApiKeysService") as MockApiSvc,
            patch(
                "src.services.flow_builder.flow_runner_service._smart_db_session",
                new=make_smart_session_patch(mock_session),
            ),
            patch.object(svc, "_emit_error_span", new=AsyncMock()),
        ):
            flow_svc_instance = MagicMock()
            flow_svc_instance.update_execution_status = AsyncMock()
            MockFlowSvc.return_value = flow_svc_instance

            bf_instance = MagicMock()
            bf_instance.kickoff = AsyncMock(return_value=kickoff_result)
            bf_instance.config = {}
            MockBF.return_value = bf_instance

            MockApiSvc.get_provider_api_key = AsyncMock(return_value=None)

            result = await svc._run_dynamic_flow(
                execution_id=1,
                job_id="job-fail",
                config={"nodes": [{"id": "n1"}], "edges": [], "flow_config": {}},
            )
            assert result.get("success") is False

    @pytest.mark.asyncio
    async def test_dynamic_flow_hitl_pause(self):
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
            patch("src.services.flow_builder.backend_flow.BackendFlow") as MockBF,
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
            patch("src.services.execution.run_records.RunRecordService"),
            patch("src.services.settings.api_keys.ApiKeysService") as MockApiSvc,
            patch(
                "src.services.flow_builder.flow_runner_service._smart_db_session",
                new=make_smart_session_patch(mock_session),
            ),
        ):
            pause_exc = FlowPausedForApprovalException(
                approval_id="appr-1",
                gate_node_id="gate-x",
                message="Please approve",
                execution_id="job-hitl",
                crew_sequence=0,
                flow_uuid="fv-1",
            )

            bf_instance = MagicMock()
            bf_instance.kickoff = AsyncMock(side_effect=pause_exc)
            bf_instance.config = {}
            MockBF.return_value = bf_instance

            flow_svc_instance = MagicMock()
            flow_svc_instance.update_execution_status = AsyncMock()
            MockFlowSvc.return_value = flow_svc_instance

            MockApiSvc.get_provider_api_key = AsyncMock(return_value=None)

            with patch(
                "src.services.execution.history.ExecutionHistoryService"
            ) as MockHist:
                hist_instance = MagicMock()
                hist_instance.set_checkpoint_active = AsyncMock()
                MockHist.return_value = hist_instance

                result = await svc._run_dynamic_flow(
                    execution_id=1,
                    job_id="job-hitl",
                    config={"nodes": [{"id": "n1"}], "edges": [], "flow_config": {}},
                )

            assert result.get("hitl_paused") is True
            assert result.get("approval_id") == "appr-1"

    @pytest.mark.asyncio
    async def test_dynamic_flow_kickoff_exception(self):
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
            patch("src.services.flow_builder.backend_flow.BackendFlow") as MockBF,
            patch("src.services.flow_builder.flow_runner_service.FlowRepository"),
            patch("src.services.execution.run_records.RunRecordService"),
            patch("src.services.settings.api_keys.ApiKeysService") as MockApiSvc,
            patch(
                "src.services.flow_builder.flow_runner_service._smart_db_session",
                new=make_smart_session_patch(mock_session),
            ),
            patch.object(svc, "_emit_error_span", new=AsyncMock()),
        ):
            bf_instance = MagicMock()
            bf_instance.kickoff = AsyncMock(side_effect=RuntimeError("crew exploded"))
            bf_instance.config = {}
            MockBF.return_value = bf_instance

            flow_svc_instance = MagicMock()
            flow_svc_instance.update_execution_status = AsyncMock()
            MockFlowSvc.return_value = flow_svc_instance

            MockApiSvc.get_provider_api_key = AsyncMock(return_value=None)

            result = await svc._run_dynamic_flow(
                execution_id=1,
                job_id="job-explode",
                config={"nodes": [{"id": "n1"}], "edges": [], "flow_config": {}},
            )
            assert result.get("success") is False
            assert "crew exploded" in result.get("error", "")
