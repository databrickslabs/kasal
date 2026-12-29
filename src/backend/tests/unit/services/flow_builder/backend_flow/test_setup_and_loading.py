"""BackendFlow construction, flow loading, callback setup and plot."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.run_tenant import RunTenantError
from src.services.flow_builder.backend_flow import BackendFlow
from src.utils.user_context import GroupContext, UserContext


class TestBackendFlowInit:

    def test_init_none_flow_id(self):
        bf = BackendFlow(job_id="j", flow_id=None)
        assert bf._flow_id is None

    def test_init_uuid_flow_id(self):
        fid = uuid.uuid4()
        bf = BackendFlow(job_id="j", flow_id=fid)
        assert bf._flow_id == fid

    def test_init_string_flow_id(self):
        fid = uuid.uuid4()
        bf = BackendFlow(job_id="j", flow_id=str(fid))
        assert bf._flow_id == fid

    def test_init_invalid_string_flow_id(self):
        with pytest.raises(ValueError):
            BackendFlow(job_id="j", flow_id="not-a-uuid")

    def test_config_setter_getter(self):
        bf = BackendFlow(job_id="job-1")
        bf.config = {"key": "value"}
        assert bf.config["key"] == "value"

    def test_repositories_setter_getter(self):
        bf = BackendFlow(job_id="job-1")
        bf.repositories = {"flow": MagicMock()}
        assert "flow" in bf.repositories


class TestLoadFlow:

    @pytest.mark.asyncio
    async def test_load_flow_no_flow_id(self):
        bf = BackendFlow(job_id="j", flow_id=None)
        with pytest.raises(ValueError, match="No flow_id provided"):
            await bf.load_flow(repository=None)

    @pytest.mark.asyncio
    async def test_load_flow_no_repository(self):
        bf = BackendFlow(job_id="j", flow_id=uuid.uuid4())
        with pytest.raises(ValueError, match="No flow repository provided"):
            await bf.load_flow(repository=None)

    @pytest.mark.asyncio
    async def test_load_flow_flow_not_found(self):
        bf = BackendFlow(job_id="j", flow_id=uuid.uuid4())
        repo = MagicMock()
        repo.get = AsyncMock(return_value=None)
        with pytest.raises(ValueError, match="not found"):
            await bf.load_flow(repository=repo)

    @pytest.mark.asyncio
    async def test_load_flow_success(self):
        fid = uuid.uuid4()
        bf = BackendFlow(job_id="j", flow_id=fid)
        flow_data = MagicMock()
        flow_data.id = fid
        flow_data.name = "Test Flow"
        flow_data.crew_id = None
        flow_data.nodes = [{"id": "n1"}]
        flow_data.edges = []
        flow_data.flow_config = {"startingPoints": []}

        repo = MagicMock()
        repo.get = AsyncMock(return_value=flow_data)

        result = await bf.load_flow(repository=repo)
        assert result["name"] == "Test Flow"
        assert bf._flow_data is not None

    @pytest.mark.asyncio
    async def test_load_flow_repo_raises(self):
        bf = BackendFlow(job_id="j", flow_id=uuid.uuid4())
        repo = MagicMock()
        repo.get = AsyncMock(side_effect=RuntimeError("db fail"))
        with pytest.raises(RuntimeError):
            await bf.load_flow(repository=repo)


class TestInitCallbacks:

    def test_init_callbacks_with_group_context(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        group_ctx = GroupContext(group_ids=["g-1"])
        bf.config = {"group_context": group_ctx}

        bf._init_callbacks()
        assert UserContext.get_group_context() is group_ctx
        assert "callbacks" in bf.config
        assert bf.config["callbacks"]["job_id"] == "job-1"

    def test_init_callbacks_group_context_raises(self):
        """A context that cannot be set stops the run; it is never swallowed."""
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf.config = {"group_context": GroupContext(group_ids=["g-1"])}

        with patch(
            "src.utils.user_context.UserContext.set_group_context",
            side_effect=RuntimeError("ctx err"),
        ):
            with pytest.raises(RuntimeError, match="ctx err"):
                bf._init_callbacks()
        assert "callbacks" not in bf.config

    def test_init_callbacks_context_without_a_teamspace_stops_the_run(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf.config = {"group_context": {"key": "value"}}

        with pytest.raises(RunTenantError, match="names no teamspace"):
            bf._init_callbacks()
        assert UserContext.get_group_context() is None

    def test_init_callbacks_no_group_context(self):
        bf = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        bf.config = {}
        bf._init_callbacks()
        # flow_id is the UUID (not None) since we created bf with a flow_id
        assert "callbacks" in bf.config
        assert bf.config["callbacks"]["job_id"] == "job-1"


class TestPlot:

    @pytest.mark.asyncio
    async def test_plot_with_plot_method(self):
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

        mock_crewai_flow = MagicMock()
        mock_crewai_flow.plot = MagicMock()

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.plot("my_diagram")

        assert result is not None
        mock_crewai_flow.plot.assert_called_once()

    @pytest.mark.asyncio
    async def test_plot_without_plot_method(self):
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

        mock_crewai_flow = MagicMock(spec=["kickoff"])

        with patch.object(bf, "flow", new=AsyncMock(return_value=mock_crewai_flow)):
            result = await bf.plot()

        assert result is None

    @pytest.mark.asyncio
    async def test_plot_exception_returns_none(self):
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

        with patch.object(
            bf, "flow", new=AsyncMock(side_effect=RuntimeError("plot fail"))
        ):
            result = await bf.plot()

        assert result is None
