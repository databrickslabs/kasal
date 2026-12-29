"""Streaming crew generation, tool resolution and run names for crew and flow runs."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import build, make_group_context


class TestDispatchStreamingCrewAndToolResolution:
    """Tests for GENERATE_CREW streaming dispatch and workspace tool resolution."""

    def _make_intent_result(
        self, intent, confidence=0.9, suggested_prompt=None, suggested_tools=None
    ):
        return {
            "intent": intent,
            "confidence": confidence,
            "extracted_info": {},
            "suggested_prompt": suggested_prompt or "test prompt",
            "suggested_tools": suggested_tools or [],
        }

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_uses_streaming(self):
        """When intent is GENERATE_CREW, create_crew_progressive is spawned via asyncio.create_task."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock()

        request = DispatcherRequest(
            message="build a research team", model="test-model", tools=["web_search"]
        )

        with patch(
            "src.services.generation.crew.dispatch.asyncio.create_task"
        ) as mock_create_task:
            await svc.dispatch(request)

            mock_create_task.assert_called_once()
            # The argument to create_task should be the coroutine from create_crew_progressive
            mock_create_task.call_args[0][0]
            # Verify create_crew_progressive was called (the coroutine was created)
            svc.crew_service.create_crew_progressive.assert_called_once()
            progressive_call = svc.crew_service.create_crew_progressive.call_args
            streaming_req = progressive_call[0][0]
            assert streaming_req.prompt == "test prompt"
            assert streaming_req.model == "test-model"
            assert streaming_req.tools == ["web_search"]

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_returns_generation_id(self):
        """Result contains generation_id (string) and type='streaming'."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock()

        request = DispatcherRequest(
            message="build a team", model="test-model", tools=["tool1"]
        )

        with patch("src.services.generation.crew.dispatch.asyncio.create_task"):
            result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "streaming"
        assert "generation_id" in gen
        assert isinstance(gen["generation_id"], str)
        # generation_id should be a valid UUID-like string (36 chars with hyphens)
        assert len(gen["generation_id"]) == 36

    @pytest.mark.asyncio
    async def test_dispatch_workspace_tools_fetched(self):
        """When request.tools is empty, ToolService.get_enabled_tools is called."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock()

        # Mock tool returned by ToolService
        mock_tool = SimpleNamespace(title="WorkspaceTool1")
        mock_tool2 = SimpleNamespace(title="WorkspaceTool2")
        mock_tools_response = SimpleNamespace(tools=[mock_tool, mock_tool2])

        mock_tool_svc_instance = MagicMock()
        mock_tool_svc_instance.get_enabled_tools = AsyncMock(
            return_value=mock_tools_response
        )

        request = DispatcherRequest(message="build a team", model="m", tools=[])

        with patch("src.services.generation.crew.dispatch.asyncio.create_task"):
            with patch(
                "src.services.tools.tool_service.ToolService",
                return_value=mock_tool_svc_instance,
            ) as mock_tool_cls:
                await svc.dispatch(request)

                mock_tool_cls.assert_called_once_with(svc.session)
                mock_tool_svc_instance.get_enabled_tools.assert_awaited_once()

                # Verify the streaming request got the workspace tools
                progressive_call = svc.crew_service.create_crew_progressive.call_args
                streaming_req = progressive_call[0][0]
                assert streaming_req.tools == ["WorkspaceTool1", "WorkspaceTool2"]

    @pytest.mark.asyncio
    async def test_dispatch_tool_fetch_failure_yields_no_tools(self):
        """When the enabled-tools fetch fails and the client sent no tools, the
        crew gets NO tools — we never fall back to the LLM's unvalidated
        suggested_tools (which could include non-enabled tools)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "generate_crew",
                suggested_tools=["FallbackTool1", "FallbackTool2"],
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock()

        mock_tool_svc_instance = MagicMock()
        mock_tool_svc_instance.get_enabled_tools = AsyncMock(
            side_effect=Exception("DB connection failed")
        )

        request = DispatcherRequest(message="build a team", model="m", tools=[])

        with patch("src.services.generation.crew.dispatch.asyncio.create_task"):
            with patch(
                "src.services.tools.tool_service.ToolService",
                return_value=mock_tool_svc_instance,
            ):
                await svc.dispatch(request)

                # No enabled set resolved + no client tools -> no tools (not suggested)
                progressive_call = svc.crew_service.create_crew_progressive.call_args
                streaming_req = progressive_call[0][0]
                assert streaming_req.tools == []

    @pytest.mark.asyncio
    async def test_dispatch_user_tools_intersected_with_enabled(self):
        """request.tools is a PREFERENCE: it's intersected with the enabled set,
        so a non-enabled client tool is dropped (enabled ones pass through)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "generate_crew",
                suggested_tools=["SuggestedTool"],
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock()

        # Workspace enables UserTool1 only; UserTool2 is not enabled.
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_enabled_tools = AsyncMock(
            return_value=SimpleNamespace(tools=[SimpleNamespace(title="UserTool1")])
        )

        request = DispatcherRequest(
            message="build a team", model="m", tools=["UserTool1", "UserTool2"]
        )

        with patch("src.services.generation.crew.dispatch.asyncio.create_task"):
            with patch(
                "src.services.tools.tool_service.ToolService",
                return_value=mock_tool_svc,
            ):
                await svc.dispatch(request)

                progressive_call = svc.crew_service.create_crew_progressive.call_args
                streaming_req = progressive_call[0][0]
                assert streaming_req.tools == [
                    "UserTool1"
                ]  # UserTool2 dropped (not enabled)


class TestExecuteCrewWithRunName:
    def _make_intent_result(self, intent, args=""):
        return {
            "intent": intent,
            "confidence": 0.9,
            "extracted_info": {"args": args},
            "suggested_prompt": "test",
            "suggested_tools": [],
        }

    def _make_mock_crew(self, name="Test Crew", crew_id="crew-1"):
        crew = MagicMock()
        crew.id = crew_id
        crew.name = name
        crew.nodes = [{"id": "node1"}]
        crew.edges = [{"id": "edge1"}]
        crew.process = "sequential"
        crew.planning = False
        crew.planning_llm = None
        crew.memory = True
        crew.verbose = True
        crew.max_rpm = None
        crew.created_at = MagicMock()
        crew.updated_at = MagicMock()
        return crew

    @pytest.mark.asyncio
    async def test_execute_crew_single_match(self):
        """When exactly one crew matches the run_name, return it for execution."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_crew", args="Test Crew")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_crew = self._make_mock_crew()
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[mock_crew])

        gc = make_group_context()
        request = DispatcherRequest(message="/run crew Test Crew", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_crew"
        assert gen["plan"]["id"] == "crew-1"
        assert gen["plan"]["name"] == "Test Crew"
        assert "Loading and executing" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_crew_exact_match_preferred(self):
        """When both exact and partial matches exist, prefer exact."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_crew", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        crew1 = self._make_mock_crew(name="test", crew_id="c1")
        crew2 = self._make_mock_crew(name="test plan", crew_id="c2")
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[crew1, crew2])

        gc = make_group_context()
        request = DispatcherRequest(message="/run crew test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_crew"
        assert gen["plan"]["id"] == "c1"

    @pytest.mark.asyncio
    async def test_execute_crew_multiple_same_name_picks_most_recent(self):
        """When multiple crews share the same name, pick the most recently updated."""
        from datetime import datetime

        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_crew", args="dup crew")
        )
        svc._log_llm_interaction = AsyncMock()

        crew1 = self._make_mock_crew(name="dup crew", crew_id="c1")
        crew1.updated_at = datetime(2026, 1, 1)
        crew1.created_at = datetime(2026, 1, 1)
        crew2 = self._make_mock_crew(name="dup crew", crew_id="c2")
        crew2.updated_at = datetime(2026, 1, 10)
        crew2.created_at = datetime(2026, 1, 10)
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[crew1, crew2])

        gc = make_group_context()
        request = DispatcherRequest(message="/run crew dup crew", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_crew"
        assert gen["plan"]["id"] == "c2"  # most recent
        assert "Loading and executing" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_crew_multiple_different_names_lists(self):
        """When multiple crews with different names match, show list."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_crew", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        crew1 = self._make_mock_crew(name="test alpha", crew_id="c1")
        crew2 = self._make_mock_crew(name="test beta", crew_id="c2")
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[crew1, crew2])

        gc = make_group_context()
        request = DispatcherRequest(message="/run crew test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_list"
        assert len(gen["plans"]) == 2
        assert "Multiple crews match" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_crew_no_match(self):
        """When no crews match the run_name."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_crew", args="nonexistent")
        )
        svc._log_llm_interaction = AsyncMock()

        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[])

        gc = make_group_context()
        request = DispatcherRequest(message="/run crew nonexistent", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_crew"
        assert gen["plan"] is None
        assert "No crew found" in gen["message"]


class TestExecuteFlowWithRunName:
    def _make_intent_result(self, intent, args=""):
        return {
            "intent": intent,
            "confidence": 0.9,
            "extracted_info": {"args": args},
            "suggested_prompt": "test",
            "suggested_tools": [],
        }

    def _make_mock_flow(self, name="Test Flow", flow_id="flow-1"):
        flow = MagicMock()
        flow.id = flow_id
        flow.name = name
        flow.nodes = [{"id": "crew-node-1", "type": "crewNode"}]
        flow.edges = [{"id": "edge1"}]
        flow.flow_config = {"start_method": "sequential"}
        flow.created_at = MagicMock()
        flow.updated_at = MagicMock()
        return flow

    @pytest.mark.asyncio
    async def test_execute_flow_no_run_name(self):
        """When no run_name, execute flow on canvas."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_flow", args="")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[])

        gc = make_group_context()
        request = DispatcherRequest(message="/run flow", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_flow"
        assert gen["flow"] is None
        assert "Executing flow on canvas" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_flow_single_match(self):
        """When exactly one flow matches the run_name."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_flow", args="Test Flow")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_flow = self._make_mock_flow()
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[mock_flow])

        gc = make_group_context()
        request = DispatcherRequest(message="/run flow Test Flow", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_flow"
        assert gen["flow"]["id"] == "flow-1"
        assert gen["flow"]["name"] == "Test Flow"
        assert gen["flow"]["flow_config"] == {"start_method": "sequential"}
        assert "Loading and executing flow" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_flow_exact_match_preferred(self):
        """When both exact and partial matches exist, prefer exact."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_flow", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        flow1 = self._make_mock_flow(name="test", flow_id="f1")
        flow2 = self._make_mock_flow(name="test flow", flow_id="f2")
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(
            return_value=[flow1, flow2]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/run flow test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_flow"
        assert gen["flow"]["id"] == "f1"

    @pytest.mark.asyncio
    async def test_execute_flow_multiple_same_name_picks_most_recent(self):
        """When multiple flows share the same name, pick the most recently updated."""
        from datetime import datetime

        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_flow", args="dup flow")
        )
        svc._log_llm_interaction = AsyncMock()

        flow1 = self._make_mock_flow(name="dup flow", flow_id="f1")
        flow1.updated_at = datetime(2026, 1, 1)
        flow1.created_at = datetime(2026, 1, 1)
        flow2 = self._make_mock_flow(name="dup flow", flow_id="f2")
        flow2.updated_at = datetime(2026, 1, 10)
        flow2.created_at = datetime(2026, 1, 10)
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(
            return_value=[flow1, flow2]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/run flow dup flow", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_flow"
        assert gen["flow"]["id"] == "f2"
        assert "Loading and executing flow" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_flow_multiple_different_names_lists(self):
        """When multiple flows with different names match, show list."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_flow", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        flow1 = self._make_mock_flow(name="test alpha", flow_id="f1")
        flow2 = self._make_mock_flow(name="test beta", flow_id="f2")
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(
            return_value=[flow1, flow2]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/run flow test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_list"
        assert len(gen["flows"]) == 2
        assert "Multiple flows match" in gen["message"]

    @pytest.mark.asyncio
    async def test_execute_flow_no_match(self):
        """When no flows match the run_name."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_flow", args="nonexistent")
        )
        svc._log_llm_interaction = AsyncMock()

        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[])

        gc = make_group_context()
        request = DispatcherRequest(message="/run flow nonexistent", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "execute_flow"
        assert gen["flow"] is None
        assert "No flow found" in gen["message"]
