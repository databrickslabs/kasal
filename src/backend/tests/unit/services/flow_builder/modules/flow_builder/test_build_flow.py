"""FlowBuilder.build_flow: validation, starting points, agents, tasks and checkpoint resume."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit.helpers.harness_double import _patches, patch_flow_modules

from .support import make_flow_data, make_task


# ===================================================================
# Tests for build_flow
# ===================================================================
class TestBuildFlowValidation:
    """Validation and early-exit paths in build_flow."""

    @pytest.mark.asyncio
    async def test_no_flow_data_raises(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        with pytest.raises(ValueError, match="No flow data"):
            await FlowBuilder.build_flow(None)

    @pytest.mark.asyncio
    async def test_empty_dict_raises(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        with pytest.raises(ValueError, match="No starting points"):
            await FlowBuilder.build_flow({"flow_config": {"startingPoints": []}})

    @pytest.mark.asyncio
    async def test_empty_flow_config_enters_warning(self):
        """flow_config is {} (empty dict, falsy) enters warning branch."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        fd = {"flow_config": {}}
        with pytest.raises(ValueError, match="No starting points"):
            await FlowBuilder.build_flow(fd)

    @pytest.mark.asyncio
    async def test_empty_flow_config_string_parse_fail(self):
        """flow_config is empty string; isinstance(str)=True but json.loads fails."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        fd = {"flow_config": ""}
        with pytest.raises(ValueError, match="Failed to build flow"):
            await FlowBuilder.build_flow(fd)

    @pytest.mark.asyncio
    async def test_empty_flow_config_string_parse_success(self):
        """Cover json.loads success path with a tricky dict."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        class _TrickyDict(dict):
            _fc_calls = 0

            def get(self, key, *args):
                if key == "flow_config":
                    self._fc_calls += 1
                    if self._fc_calls == 1:
                        return {}
                    return '{"startingPoints": []}'
                return super().get(key, *args)

        fd = _TrickyDict({"_dummy": True})  # non-empty so truthiness passes
        with pytest.raises(ValueError, match="No starting points"):
            await FlowBuilder.build_flow(fd)


class TestBuildFlowCheckpointEdges:
    """Edges with checkpoint=true enable persistence."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "edge_data",
        [{"checkpoint": True}, {"checkpoint": False, "hitl": {"enabled": True}}],
    )
    async def test_checkpoint_edge_enables_persistence(self, edge_data):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        fd = make_flow_data(edges=[{"data": edge_data}])

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None


class TestBuildFlowStartingPointExtraction:
    """Extraction of task IDs from various starting point formats."""

    @pytest.mark.asyncio
    async def test_crew_node_format(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        sp = [{"nodeType": "crewNode", "nodeData": {"allTasks": [{"id": "t1"}]}}]
        fd = make_flow_data(starting_points=sp)

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None

    @pytest.mark.asyncio
    async def test_agent_node_skipped(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        sp = [
            {"nodeType": "agentNode"},
            {"taskId": "t1"},
        ]
        fd = make_flow_data(starting_points=sp)

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None

    @pytest.mark.asyncio
    async def test_task_not_in_all_tasks(self):
        """Extracted task ID not in all_tasks logs error."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        # Starting point refs task-999 which is not in all_tasks
        sp = [{"taskId": "task-999"}]
        fd = make_flow_data(starting_points=sp)

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None

    @pytest.mark.asyncio
    async def test_no_start_methods_warning(self):
        """When dynamic_flow has no starting_point_ methods, logs error."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        # Return empty starting points (no methods, but with a crew that has no tasks)
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        fd = make_flow_data()

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None


class TestBuildFlowCheckpointResume:
    """Checkpoint resume paths in build_flow."""

    @pytest.mark.asyncio
    async def test_resume_loads_checkpoint_outputs(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        # Mock repositories
        exec_hist_repo = AsyncMock()
        exec_hist_repo.get_run_by_job_id = AsyncMock(
            return_value=MagicMock(job_id="job-123", group_id="g", checkpoint_data=None)
        )
        exec_trace_repo = AsyncMock()
        exec_trace_repo.get_crew_outputs_for_resume = AsyncMock(
            return_value={"Crew1": "output1" * 100}
        )
        repos = {
            "execution_history": exec_hist_repo,
            "execution_trace": exec_trace_repo,
        }

        fd = make_flow_data()

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(
                fd,
                repositories=repos,
                resume_from_execution_id="exec-1",
                group_id="g",
                resume_from_crew_sequence=1,
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_resume_execution_not_found(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        exec_hist_repo = AsyncMock()
        exec_hist_repo.get_run_by_job_id = AsyncMock(return_value=None)
        exec_trace_repo = AsyncMock()
        repos = {
            "execution_history": exec_hist_repo,
            "execution_trace": exec_trace_repo,
        }

        fd = make_flow_data()

        with patch_flow_modules(p):
            with pytest.raises(ValueError, match="Resume execution not found"):
                await FlowBuilder.build_flow(
                    fd,
                    repositories=repos,
                    resume_from_execution_id="no-such",
                    group_id="g",
                )

    @pytest.mark.asyncio
    async def test_resume_missing_repos(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        fd = make_flow_data()

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(
                fd, repositories={}, resume_from_execution_id="exec-1"
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_resume_exception_during_load(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        exec_hist_repo = AsyncMock()
        exec_hist_repo.get_run_by_job_id = AsyncMock(side_effect=RuntimeError("db err"))
        repos = {"execution_history": exec_hist_repo, "execution_trace": AsyncMock()}

        fd = make_flow_data()

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(
                fd, repositories=repos, resume_from_execution_id="exec-1", group_id="g"
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_build_flow_exception_wraps(self):
        """Exceptions during build are wrapped in ValueError."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            side_effect=RuntimeError("boom")
        )

        fd = make_flow_data()

        with patch_flow_modules(p):
            with pytest.raises(ValueError, match="Failed to build flow"):
                await FlowBuilder.build_flow(fd)


# ===================================================================
# Additional tests to cover remaining lines
# ===================================================================
class TestBuildFlowAgentCollection:
    """Cover lines 154-157: building all_agents from all_tasks."""

    @pytest.mark.asyncio
    async def test_agents_built_from_tasks(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1", agent_role="Researcher")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )

        def populate_tasks(fc, all_tasks_dict, *args, **kwargs):
            all_tasks_dict["t1"] = task1
            return [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            side_effect=populate_tasks
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        fd = make_flow_data()

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None


class TestBuildFlowTaskValidation:
    """Cover line 210: task ID found in all_tasks."""

    @pytest.mark.asyncio
    async def test_task_found_in_all_tasks(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )

        def populate_tasks(fc, all_tasks_dict, *args, **kwargs):
            all_tasks_dict["t1"] = task1
            return [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            side_effect=populate_tasks
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        fd = make_flow_data(starting_points=[{"taskId": "t1"}])

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(fd)
            assert flow is not None


class TestBuildFlowMissingRepos:
    """Cover line 241: missing repos for checkpoint loading."""

    @pytest.mark.asyncio
    async def test_missing_execution_trace_repo(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        task1 = make_task("t1")
        p = _patches()
        p["FlowConfigManager"].collect_agent_mcp_requirements = AsyncMock(
            return_value={}
        )
        p["FlowProcessorManager"].process_starting_points = AsyncMock(
            return_value=[("starting_point_0", ["t1"], [task1], "Crew1", {})]
        )
        p["FlowProcessorManager"].process_listeners = AsyncMock(return_value=[])
        p["FlowProcessorManager"].process_routers = AsyncMock(return_value=[])

        repos = {
            "execution_history": AsyncMock(
                get_run_by_job_id=AsyncMock(
                    return_value=MagicMock(
                        job_id="job", group_id="g", checkpoint_data=None
                    )
                )
            ),
            "execution_trace": None,
        }

        fd = make_flow_data()

        with patch_flow_modules(p):
            flow = await FlowBuilder.build_flow(
                fd, repositories=repos, resume_from_execution_id="exec-1", group_id="g"
            )
            assert flow is not None
