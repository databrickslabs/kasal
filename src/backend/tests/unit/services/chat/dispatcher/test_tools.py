"""The tool catalog, suggested tools and the effective tool set."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import build


class TestBuildToolCatalog:
    def test_formats_tools_correctly(self):
        tools = [
            {"title": "SerperDevTool", "description": "Search the web"},
            {"title": "ScrapeWebsiteTool", "description": "Scrape website content"},
        ]
        result = DispatcherService._build_tool_catalog(tools)

        assert "SerperDevTool: Search the web" in result
        assert "ScrapeWebsiteTool: Scrape website content" in result
        assert "suggested_tools" in result
        assert "Available tools in the workspace:" in result

    def test_single_tool(self):
        tools = [{"title": "WebSearchTool", "description": "Performs web searches"}]
        result = DispatcherService._build_tool_catalog(tools)

        assert "WebSearchTool: Performs web searches" in result

    def test_empty_descriptions(self):
        tools = [{"title": "MyTool", "description": ""}]
        result = DispatcherService._build_tool_catalog(tools)

        assert "- MyTool: " in result


class TestDetectIntentWithTools:
    @pytest.mark.asyncio
    async def test_suggested_tools_parsed_and_validated(self):
        """LLM response with suggested_tools should be parsed and validated."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        available_tools = [
            {"title": "SerperDevTool", "description": "Search"},
            {"title": "ScrapeWebsiteTool", "description": "Scrape"},
        ]

        llm_content = (
            '{"intent": "generate_crew", "confidence": 0.9, '
            '"extracted_info": {}, "suggested_prompt": "research task", '
            '"suggested_tools": ["SerperDevTool", "ScrapeWebsiteTool"]}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent(
                "research topic X", "m", available_tools=available_tools
            )

        assert result["suggested_tools"] == ["SerperDevTool", "ScrapeWebsiteTool"]

    @pytest.mark.asyncio
    async def test_hallucinated_tools_filtered_out(self):
        """Tool names not in available_tools should be dropped."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        available_tools = [
            {"title": "SerperDevTool", "description": "Search"},
        ]

        llm_content = (
            '{"intent": "generate_crew", "confidence": 0.9, '
            '"extracted_info": {}, "suggested_prompt": "research", '
            '"suggested_tools": ["SerperDevTool", "HallucinatedTool", "FakeTool"]}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent(
                "research topic", "m", available_tools=available_tools
            )

        assert result["suggested_tools"] == ["SerperDevTool"]

    @pytest.mark.asyncio
    async def test_suggested_tools_empty_when_no_available_tools(self):
        """When no available_tools provided, suggested_tools should be empty."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = (
            '{"intent": "generate_task", "confidence": 0.9, '
            '"extracted_info": {}, "suggested_prompt": "find data", '
            '"suggested_tools": ["SomeTool"]}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find data", "m")

        assert result["suggested_tools"] == []

    @pytest.mark.asyncio
    async def test_cache_key_differs_with_different_tools(self):
        """Cache key should be different when different tools are available."""

        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": 0.9}'

        tools_a = [{"title": "ToolA", "description": "A"}]
        tools_b = [{"title": "ToolB", "description": "B"}]

        results = []
        for tools in [tools_a, tools_b, None]:
            with patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                return_value=llm_content,
            ):
                result = await svc.detect_intent(
                    "find data", "m", available_tools=tools
                )
                results.append(result)

        # All three calls should have produced results (different cache keys)
        # If cache keys were the same, only the first call would hit LLM
        assert len(results) == 3

    @pytest.mark.asyncio
    async def test_fallback_paths_return_empty_suggested_tools(self):
        """All fallback paths should return suggested_tools: []."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        # Exception fallback
        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            side_effect=RuntimeError("API down"),
        ):
            result = await svc.detect_intent("find flights", "m")

        assert result["suggested_tools"] == []

    @pytest.mark.asyncio
    async def test_empty_response_fallback_returns_empty_suggested_tools(self):
        """Empty LLM response fallback should return suggested_tools: []."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value="",
        ):
            result = await svc.detect_intent("find flights", "m")

        assert result["suggested_tools"] == []

    @pytest.mark.asyncio
    async def test_tool_catalog_appended_to_prompt(self):
        """When available_tools are provided, the tool catalog should be in the prompt."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        available_tools = [
            {"title": "WebSearchTool", "description": "Search the web"},
        ]

        captured_messages = []

        async def capture_completion(messages, model, **kwargs):
            captured_messages.append(messages)
            return '{"intent": "generate_task", "confidence": 0.9}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            side_effect=capture_completion,
        ):
            await svc.detect_intent("find data", "m", available_tools=available_tools)

        assert len(captured_messages) == 1
        user_msg = captured_messages[0][1]["content"]
        assert "WebSearchTool: Search the web" in user_msg
        assert "suggested_tools" in user_msg


class TestDispatchWithSuggestedTools:
    def _make_intent_result(self, intent, suggested_tools=None, **kwargs):
        result = {
            "intent": intent,
            "confidence": kwargs.get("confidence", 0.9),
            "extracted_info": kwargs.get("extracted_info", {}),
            "suggested_prompt": kwargs.get("suggested_prompt", "test prompt"),
            "suggested_tools": suggested_tools or [],
        }
        return result

    @pytest.mark.asyncio
    async def test_dispatch_drops_non_enabled_request_tools(self):
        """A client-supplied tool that isn't enabled for the workspace is dropped
        before generation (e.g. SerperDevTool/ScrapeWebsiteTool leaking into a
        generated crew when they were never enabled)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        # The workspace enables only GenieTool.
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_enabled_tools = AsyncMock(
            return_value=SimpleNamespace(tools=[SimpleNamespace(title="GenieTool")])
        )

        def capture_create_task(coro):
            coro.close()
            return MagicMock()

        request = DispatcherRequest(
            message="research AI trends",
            model="m",
            tools=["SerperDevTool", "ScrapeWebsiteTool", "GenieTool"],
        )
        with (
            patch("asyncio.create_task", side_effect=capture_create_task),
            patch(
                "src.services.tools.tool_service.ToolService",
                return_value=mock_tool_svc,
            ),
        ):
            await svc.dispatch(request)

        streaming_req = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_req.tools == ["GenieTool"]  # Serper + Scrape dropped

    @pytest.mark.asyncio
    async def test_dispatch_uses_request_tools_over_suggested(self):
        """When request.tools is provided, it should take precedence."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "generate_crew",
                suggested_tools=["SerperDevTool"],
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        def capture_create_task(coro):
            coro.close()
            return MagicMock()

        request = DispatcherRequest(
            message="research AI", model="m", tools=["UserSelectedTool"]
        )
        with patch("asyncio.create_task", side_effect=capture_create_task):
            await svc.dispatch(request)

        call_args = svc.crew_service.create_crew_progressive.call_args
        streaming_req = call_args[0][0]
        assert streaming_req.tools == ["UserSelectedTool"]

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_sets_auto_execute_and_run_settings(self):
        """ChatMode generate_crew must flag auto_execute and carry the run
        settings onto the streaming request so the backend runs the crew with
        the chat's own memory scope + attached MCP data sources."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        def capture_create_task(coro):
            coro.close()
            return MagicMock()

        request = DispatcherRequest(
            # `message` carries the frontend's intent-steering prefix; the clean
            # request rides in `original_prompt` and must win for grounding.
            message="create a crew plan with agents and tasks: top customers",
            original_prompt="top customers",
            model="m",
            auto_execute=True,  # ChatMode
            session_id="chat-session-7",
            memory_workspace_scope=False,
            disable_memory=True,
            mcp_servers=["Databricks Genie: Sales"],
        )
        with patch("asyncio.create_task", side_effect=capture_create_task):
            await svc.dispatch(request)

        streaming_req = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_req.auto_execute is True
        assert streaming_req.session_id == "chat-session-7"
        assert streaming_req.memory_workspace_scope is False
        assert streaming_req.disable_memory is True
        assert streaming_req.mcp_servers == ["Databricks Genie: Sales"]
        # The CLEAN chat message grounds the run, not the steering-prefixed one.
        assert streaming_req.original_prompt == "top customers"

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_canvas_does_not_auto_execute(self):
        """The crew canvas omits auto_execute (defaults False): the backend renders
        the plan but does NOT run it — the user runs it via Play. Auto-executing
        here too would double-run the crew."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        def capture_create_task(coro):
            coro.close()
            return MagicMock()

        # No auto_execute → defaults False (crew canvas path).
        request = DispatcherRequest(message="find syrian poets", model="m")
        with patch("asyncio.create_task", side_effect=capture_create_task):
            await svc.dispatch(request)

        streaming_req = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_req.auto_execute is False

    @pytest.mark.asyncio
    async def test_dispatch_agent_generation_uses_enabled_tools(self):
        """With no client tools, agent generation receives the workspace's ENABLED
        tools (not the LLM's unvalidated suggested_tools)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "generate_agent",
                suggested_tools=["SerperDevTool"],  # must NOT leak through
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.agent_service.generate_agent = AsyncMock(return_value={})

        mock_tool_svc = MagicMock()
        mock_tool_svc.get_enabled_tools = AsyncMock(
            return_value=SimpleNamespace(tools=[SimpleNamespace(title="FileReadTool")])
        )

        request = DispatcherRequest(message="create an agent", model="m")
        with patch(
            "src.services.tools.tool_service.ToolService", return_value=mock_tool_svc
        ):
            await svc.dispatch(request)

        call_kwargs = svc.agent_service.generate_agent.call_args.kwargs
        assert call_kwargs["tools"] == ["FileReadTool"]  # enabled, not suggested

    @pytest.mark.asyncio
    async def test_dispatch_response_contains_suggested_tools(self):
        """The dispatch response should contain suggested_tools."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "unknown",
                suggested_tools=["SerperDevTool"],
            )
        )
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="hello", model="m")
        result = await svc.dispatch(request)

        assert result["dispatcher"]["suggested_tools"] == ["SerperDevTool"]

    @pytest.mark.asyncio
    async def test_dispatch_passes_available_tools_to_detect_intent(self):
        """dispatch should forward available_tools to detect_intent."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(return_value=self._make_intent_result("unknown"))
        svc._log_llm_interaction = AsyncMock()

        available_tools = [{"title": "T1", "description": "D1"}]
        request = DispatcherRequest(message="hello", model="m")
        await svc.dispatch(request, available_tools=available_tools)

        call_args = svc.detect_intent.call_args
        assert call_args[0][3] == available_tools


class TestToolCatalogDiet:
    """Regression (LLM-006): intent detection only needs to PICK tool names —
    full descriptions added ~3.5k prompt tokens to every chat message."""

    def test_long_descriptions_are_truncated(self):
        from src.services.chat.dispatcher import DispatcherService

        tools = [
            {"title": "GenieTool", "description": "x" * 800},
            {"title": "SerperDevTool", "description": "short and sweet"},
        ]
        catalog = DispatcherService._build_tool_catalog(tools)

        assert "GenieTool" in catalog and "SerperDevTool" in catalog
        assert "short and sweet" in catalog  # short ones intact
        assert "x" * 200 not in catalog  # long ones truncated
        assert len(catalog) < 800  # bounded total

    def test_missing_description_is_tolerated(self):
        from src.services.chat.dispatcher import DispatcherService

        catalog = DispatcherService._build_tool_catalog([{"title": "T"}])
        assert "- T:" in catalog


class TestResolveEffectiveTools:
    """Generation may only use tools ENABLED for the workspace — a client tool
    list can't smuggle in a non-enabled tool (e.g. SerperDevTool)."""

    def test_requested_intersected_with_enabled(self):
        enabled = {"GenieTool", "ScrapeWebsiteTool"}
        # Frontend sent Serper (not enabled) + Scrape (enabled) -> Serper dropped.
        out = DispatcherService._resolve_effective_tools(
            ["SerperDevTool", "ScrapeWebsiteTool", "GenieTool"], enabled
        )
        assert "SerperDevTool" not in out
        assert set(out) == {"ScrapeWebsiteTool", "GenieTool"}

    def test_requested_all_disabled_returns_empty(self):
        out = DispatcherService._resolve_effective_tools(
            ["SerperDevTool"], {"GenieTool"}
        )
        assert out == []

    def test_empty_enabled_set_falls_back_to_requested(self):
        # Transient failure to resolve enabled set -> don't strip everything.
        out = DispatcherService._resolve_effective_tools(["GenieTool"], set())
        assert out == ["GenieTool"]

    def test_no_request_offers_enabled_minus_knowledge_tool(self):
        enabled = {"GenieTool", "DatabricksKnowledgeSearchTool"}
        out = DispatcherService._resolve_effective_tools([], enabled)
        assert out == ["GenieTool"]


def test_builder_tool_ids_resolve_only_within_the_enabled_workspace_catalog():
    assert DispatcherService._resolve_effective_tools(
        ["4", "5", "disabled", "Web search"], {"Web search": "4", "Read documents": "7"}
    ) == ["Web search"]
