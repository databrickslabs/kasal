"""BackendFlow.flow: building the engine flow from saved or unsaved config."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.run_tenant import RunTenantError
from src.services.flow_builder.backend_flow import BackendFlow
from src.utils.user_context import GroupContext, UserContext


class TestFlowMethod:

    @pytest.mark.asyncio
    async def test_flow_with_no_flow_data_raises(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf._flow_data = None
        bf._config = {}
        bf._repositories = {"flow": None}

        with pytest.raises(ValueError):
            await bf.flow()

    @pytest.mark.asyncio
    async def test_flow_unsaved_flow_from_config(self):
        bf = BackendFlow(job_id="job-1", flow_id=None)
        bf._flow_data = None
        bf._config = {
            "nodes": [{"id": "n1"}],
            "edges": [],
            "flow_config": {"startingPoints": []},
            "name": "Unsaved",
        }
        bf._repositories = {}

        with patch(
            "src.services.flow_builder.backend_flow.FlowBuilder.build_flow",
            new=AsyncMock(return_value=MagicMock()),
        ):
            result = await bf.flow()
        assert result is not None

    @pytest.mark.asyncio
    async def test_flow_sets_group_context(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        group_ctx = GroupContext(group_ids=["g-1"])
        bf._config = {"group_context": group_ctx}

        with patch(
            "src.services.flow_builder.backend_flow.FlowBuilder.build_flow",
            new=AsyncMock(return_value=MagicMock()),
        ):
            await bf.flow()
        assert UserContext.get_group_context() is group_ctx

    @pytest.mark.asyncio
    async def test_flow_stops_when_the_group_context_cannot_be_set(self):
        """Fail-closed: the flow is never built under a context that did not apply."""
        bf = BackendFlow(job_id="job-1")
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        bf._config = {"group_context": GroupContext(group_ids=["g-1"])}
        build_flow = AsyncMock(return_value=MagicMock())

        with (
            patch(
                "src.utils.user_context.UserContext.set_group_context",
                side_effect=RuntimeError("context store unavailable"),
            ),
            patch(
                "src.services.flow_builder.backend_flow.FlowBuilder.build_flow",
                new=build_flow,
            ),
        ):
            with pytest.raises(RuntimeError, match="context store unavailable"):
                await bf.flow()
        build_flow.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_kickoff_fails_the_run_when_the_context_did_not_take(self):
        bf = BackendFlow(job_id="job-1")
        bf._config = {"group_context": GroupContext(group_ids=["g-1"])}
        with (
            patch(
                "src.services.execution.run_tenant.UserContext.get_group_context",
                return_value=None,
            ),
            pytest.raises(RunTenantError, match="did not take effect"),
        ):
            await bf.kickoff()

    @pytest.mark.asyncio
    async def test_flow_load_from_db_when_no_flow_data_no_nodes(self):
        fid = uuid.uuid4()
        bf = BackendFlow(job_id="j", flow_id=fid)
        bf._flow_data = None
        bf._config = {}  # No nodes

        flow_repo = MagicMock()
        flow_data = MagicMock()
        flow_data.id = fid
        flow_data.name = "DB Flow"
        flow_data.crew_id = None
        flow_data.nodes = [{"id": "n1"}]
        flow_data.edges = []
        flow_data.flow_config = {"startingPoints": []}
        flow_repo.get = AsyncMock(return_value=flow_data)
        bf._repositories = {"flow": flow_repo}

        with patch(
            "src.services.flow_builder.backend_flow.FlowBuilder.build_flow",
            new=AsyncMock(return_value=MagicMock()),
        ):
            result = await bf.flow()
        assert result is not None

    @pytest.mark.asyncio
    async def test_flow_build_error_raises_value_error(self):
        bf = BackendFlow(job_id="job-1")
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        bf._config = {}

        with patch(
            "src.services.flow_builder.backend_flow.FlowBuilder.build_flow",
            new=AsyncMock(side_effect=RuntimeError("build fail")),
        ):
            with pytest.raises(ValueError, match="Failed to create flow"):
                await bf.flow()

    @pytest.mark.asyncio
    async def test_flow_with_resume_params(self):
        bf = BackendFlow(job_id="job-1")
        bf._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        bf._config = {
            "resume_from_flow_uuid": "uuid-x",
            "resume_from_crew_sequence": 2,
            "resume_from_execution_id": "exec-1",
        }

        mock_dynamic_flow = MagicMock()
        with patch(
            "src.services.flow_builder.backend_flow.FlowBuilder.build_flow",
            new=AsyncMock(return_value=mock_dynamic_flow),
        ):
            result = await bf.flow()
        assert result is mock_dynamic_flow
