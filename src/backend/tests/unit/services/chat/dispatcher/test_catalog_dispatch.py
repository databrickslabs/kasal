"""Dispatching catalog and flow commands."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import build, make_group_context


class TestCatalogDispatch:
    def _make_intent_result(self, intent, confidence=1.0, args=""):
        return {
            "intent": intent,
            "confidence": confidence,
            "extracted_info": {"command": f"/{intent.split('_')[1]}", "args": args},
            "suggested_prompt": f"/{intent.split('_')[1]} {args}".strip(),
            "suggested_tools": [],
        }

    def _make_mock_crew(self, name="Test Crew", crew_id="crew-1"):
        crew = MagicMock()
        crew.id = crew_id
        crew.name = name
        crew.agent_ids = ["a1", "a2"]
        crew.task_ids = ["t1"]
        crew.nodes = [{"id": "node1"}]
        crew.edges = [{"id": "edge1"}]
        crew.process = "sequential"
        crew.planning = False
        crew.planning_llm = None
        crew.memory = True
        crew.verbose = True
        crew.max_rpm = None
        crew.created_at = MagicMock()
        crew.created_at.isoformat.return_value = "2026-01-01T00:00:00"
        crew.updated_at = MagicMock()
        crew.updated_at.isoformat.return_value = "2026-01-02T00:00:00"
        return crew

    @pytest.mark.asyncio
    async def test_catalog_list_returns_plans(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_list")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_crew = self._make_mock_crew()
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[mock_crew])

        gc = make_group_context()
        request = DispatcherRequest(message="/list", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_list"
        assert len(gen["plans"]) == 1
        assert gen["plans"][0]["name"] == "Test Crew"
        assert gen["plans"][0]["agent_count"] == 2
        assert gen["plans"][0]["task_count"] == 1
        assert "Found 1 plan(s)" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_load_exact_match(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_load", args="Test Crew")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_crew = self._make_mock_crew()
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[mock_crew])

        gc = make_group_context()
        request = DispatcherRequest(message="/load Test Crew", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_load"
        assert gen["plan"]["name"] == "Test Crew"
        assert gen["plan"]["nodes"] == [{"id": "node1"}]
        assert gen["plan"]["edges"] == [{"id": "edge1"}]
        assert "Loaded plan" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_load_partial_match_multiple(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_load", args="Test")
        )
        svc._log_llm_interaction = AsyncMock()

        crew1 = self._make_mock_crew(name="Test Alpha", crew_id="c1")
        crew2 = self._make_mock_crew(name="Test Beta", crew_id="c2")
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[crew1, crew2])

        gc = make_group_context()
        request = DispatcherRequest(message="/load Test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_list"
        assert len(gen["plans"]) == 2
        assert "Multiple plans match" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_load_duplicate_names_loads_most_recent(self):
        """When multiple plans share the exact same name, load the most recent one."""
        from datetime import datetime

        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_load", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        crew1 = self._make_mock_crew(name="test", crew_id="c1")
        crew1.updated_at = datetime(2026, 1, 1)
        crew1.created_at = datetime(2026, 1, 1)
        crew2 = self._make_mock_crew(name="test", crew_id="c2")
        crew2.updated_at = datetime(2026, 1, 5)
        crew2.created_at = datetime(2026, 1, 5)
        crew3 = self._make_mock_crew(name="test", crew_id="c3")
        crew3.updated_at = datetime(2026, 1, 3)
        crew3.created_at = datetime(2026, 1, 3)
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(
            return_value=[crew1, crew2, crew3]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/load test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_load"
        assert gen["plan"]["id"] == "c2"  # most recent
        assert gen["plan"]["name"] == "test"
        assert "most recent" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_load_exact_match_preferred_over_partial(self):
        """Exact name match is preferred even when partial matches exist."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_load", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        crew1 = self._make_mock_crew(name="test", crew_id="c1")
        crew2 = self._make_mock_crew(name="test plan", crew_id="c2")
        crew3 = self._make_mock_crew(name="my test", crew_id="c3")
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(
            return_value=[crew1, crew2, crew3]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/load test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_load"
        assert gen["plan"]["id"] == "c1"
        assert gen["plan"]["name"] == "test"
        assert "Loaded plan" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_load_no_match(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_load", args="nonexistent")
        )
        svc._log_llm_interaction = AsyncMock()

        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[])

        gc = make_group_context()
        request = DispatcherRequest(message="/load nonexistent", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_load"
        assert gen["plan"] is None
        assert "No plan found" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_load_no_args_returns_list(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_load", args="")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_crew = self._make_mock_crew()
        svc.catalog_service = AsyncMock()
        svc.catalog_service.find_by_group = AsyncMock(return_value=[mock_crew])

        gc = make_group_context()
        request = DispatcherRequest(message="/load", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_list"
        assert "No plan name specified" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_save_returns_action_flag(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_save", args="")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.catalog_service = AsyncMock()

        request = DispatcherRequest(message="/save", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_save"
        assert gen["action"] == "open_save_dialog"
        assert gen["suggested_name"] is None

    @pytest.mark.asyncio
    async def test_catalog_save_with_name(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "catalog_save", args="My Research Plan"
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.catalog_service = AsyncMock()

        request = DispatcherRequest(message="/save My Research Plan", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_save"
        assert gen["suggested_name"] == "My Research Plan"
        assert "My Research Plan" in gen["message"]

    @pytest.mark.asyncio
    async def test_catalog_schedule_returns_action_flag(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_schedule")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.catalog_service = AsyncMock()

        request = DispatcherRequest(message="/schedule", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_schedule"
        assert gen["action"] == "open_schedule_dialog"

    @pytest.mark.asyncio
    async def test_catalog_help_returns_commands(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("catalog_help")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.catalog_service = AsyncMock()

        request = DispatcherRequest(message="/help", model="m")
        # /delete is listed for editors and admins (see test_catalog_delete.py).
        editor = make_group_context(user_role="editor")
        result = await svc.dispatch(request, group_context=editor)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_help"
        assert "/list" in gen["message"]
        assert "/load" in gen["message"]
        assert "/save" in gen["message"]
        assert "/run" in gen["message"]
        assert "/schedule" in gen["message"]
        assert "/help" in gen["message"]
        assert "/list flows" in gen["message"]
        assert "/load flow" in gen["message"]
        assert "/save flow" in gen["message"]
        assert "/run flow" in gen["message"]
        assert "/delete crew" in gen["message"]
        assert "/delete flow" in gen["message"]


class TestFlowDispatch:
    def _make_intent_result(self, intent, confidence=1.0, args=""):
        return {
            "intent": intent,
            "confidence": confidence,
            "extracted_info": {"command": "/flow", "args": args},
            "suggested_prompt": f"/flow {args}".strip(),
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
        flow.created_at.isoformat.return_value = "2026-01-01T00:00:00"
        flow.updated_at = MagicMock()
        flow.updated_at.isoformat.return_value = "2026-01-02T00:00:00"
        return flow

    @pytest.mark.asyncio
    async def test_flow_list_returns_flows(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_list")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_flow = self._make_mock_flow()
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[mock_flow])

        gc = make_group_context()
        request = DispatcherRequest(message="/list flows", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_list"
        assert len(gen["flows"]) == 1
        assert gen["flows"][0]["name"] == "Test Flow"
        assert gen["flows"][0]["node_count"] == 1
        assert "Found 1 flow(s)" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_load_exact_match(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_load", args="Test Flow")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_flow = self._make_mock_flow()
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[mock_flow])

        gc = make_group_context()
        request = DispatcherRequest(message="/load flow Test Flow", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_load"
        assert gen["flow"]["name"] == "Test Flow"
        assert gen["flow"]["nodes"] == [{"id": "crew-node-1", "type": "crewNode"}]
        assert gen["flow"]["edges"] == [{"id": "edge1"}]
        assert gen["flow"]["flow_config"] == {"start_method": "sequential"}
        assert "Loaded flow" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_load_multiple_matches(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_load", args="Test")
        )
        svc._log_llm_interaction = AsyncMock()

        flow1 = self._make_mock_flow(name="Test Alpha", flow_id="f1")
        flow2 = self._make_mock_flow(name="Test Beta", flow_id="f2")
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(
            return_value=[flow1, flow2]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/load flow Test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_list"
        assert len(gen["flows"]) == 2
        assert "Multiple flows match" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_load_duplicate_names_loads_most_recent(self):
        """When multiple flows share the exact same name, load the most recent one."""
        from datetime import datetime

        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_load", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        flow1 = self._make_mock_flow(name="test", flow_id="f1")
        flow1.updated_at = datetime(2026, 1, 1)
        flow1.created_at = datetime(2026, 1, 1)
        flow2 = self._make_mock_flow(name="test", flow_id="f2")
        flow2.updated_at = datetime(2026, 1, 5)
        flow2.created_at = datetime(2026, 1, 5)
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(
            return_value=[flow1, flow2]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/load flow test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_load"
        assert gen["flow"]["id"] == "f2"  # most recent
        assert gen["flow"]["name"] == "test"
        assert "most recent" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_load_exact_match_preferred_over_partial(self):
        """Exact name match is preferred even when partial matches exist."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_load", args="test")
        )
        svc._log_llm_interaction = AsyncMock()

        flow1 = self._make_mock_flow(name="test", flow_id="f1")
        flow2 = self._make_mock_flow(name="test flow", flow_id="f2")
        flow3 = self._make_mock_flow(name="my test", flow_id="f3")
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(
            return_value=[flow1, flow2, flow3]
        )

        gc = make_group_context()
        request = DispatcherRequest(message="/load flow test", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_load"
        assert gen["flow"]["id"] == "f1"
        assert gen["flow"]["name"] == "test"
        assert "Loaded flow" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_load_no_match(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_load", args="nonexistent")
        )
        svc._log_llm_interaction = AsyncMock()

        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[])

        gc = make_group_context()
        request = DispatcherRequest(message="/load flow nonexistent", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_load"
        assert gen["flow"] is None
        assert "No flow found" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_load_no_args_returns_list(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_load", args="")
        )
        svc._log_llm_interaction = AsyncMock()

        mock_flow = self._make_mock_flow()
        svc.flow_service = AsyncMock()
        svc.flow_service.get_all_flows_for_group = AsyncMock(return_value=[mock_flow])

        gc = make_group_context()
        request = DispatcherRequest(message="/load flow", model="m")
        result = await svc.dispatch(request, group_context=gc)

        gen = result["generation_result"]
        assert gen["type"] == "flow_list"
        assert len(gen["flows"]) == 1
        assert "No flow name specified" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_save_returns_action(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_save", args="My Flow")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.flow_service = AsyncMock()

        request = DispatcherRequest(message="/save flow My Flow", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "flow_save"
        assert gen["action"] == "open_save_flow_dialog"
        assert gen["suggested_name"] == "My Flow"
        assert "Saving flow 'My Flow'" in gen["message"]

    @pytest.mark.asyncio
    async def test_flow_save_no_name(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("flow_save", args="")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.flow_service = AsyncMock()

        request = DispatcherRequest(message="/save flow", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "flow_save"
        assert gen["action"] == "open_save_flow_dialog"
        assert gen["suggested_name"] is None
        assert "Opening save flow dialog" in gen["message"]
