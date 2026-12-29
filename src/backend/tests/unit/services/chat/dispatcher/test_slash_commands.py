"""Slash-command detection: crew, flow, delete and catalog help."""

from unittest.mock import AsyncMock, patch

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import build


class TestSlashCommandDetection:
    # --- Bare commands (no qualifier) show usage help ---

    def test_bare_list_shows_help(self):
        result = DispatcherService._detect_slash_command("/list")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert result["extracted_info"]["command_help"].startswith("Usage:")
        assert "/list crews" in result["extracted_info"]["command_help"]
        assert "/list flows" in result["extracted_info"]["command_help"]

    def test_bare_load_shows_help(self):
        result = DispatcherService._detect_slash_command("/load")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/load crew" in result["extracted_info"]["command_help"]

    def test_bare_load_with_unqualified_name_shows_help(self):
        result = DispatcherService._detect_slash_command("/load my-research-plan")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/load crew" in result["extracted_info"]["command_help"]

    def test_bare_save_shows_help(self):
        result = DispatcherService._detect_slash_command("/save My Plan")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/save crew" in result["extracted_info"]["command_help"]

    def test_bare_run_shows_help(self):
        result = DispatcherService._detect_slash_command("/run")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/run crew" in result["extracted_info"]["command_help"]

    def test_bare_exec_shows_help(self):
        result = DispatcherService._detect_slash_command("/exec")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/run crew" in result["extracted_info"]["command_help"]

    def test_bare_schedule_shows_help(self):
        result = DispatcherService._detect_slash_command("/schedule")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/schedule crew" in result["extracted_info"]["command_help"]

    # --- Qualified crew commands ---

    def test_list_crews(self):
        result = DispatcherService._detect_slash_command("/list crews")
        assert result is not None
        assert result["intent"] == "catalog_list"
        assert result["confidence"] == 1.0
        assert result["source"] == "slash_command"
        assert result["extracted_info"]["command"] == "/list"
        assert result["extracted_info"]["args"] == ""
        assert result["suggested_tools"] == []

    def test_load_crew_with_name(self):
        result = DispatcherService._detect_slash_command("/load crew my-research-plan")
        assert result is not None
        assert result["intent"] == "catalog_load"
        assert result["extracted_info"]["args"] == "my-research-plan"

    def test_load_crew_without_name(self):
        result = DispatcherService._detect_slash_command("/load crew")
        assert result is not None
        assert result["intent"] == "catalog_load"
        assert result["extracted_info"]["args"] == ""

    def test_save_crew_with_name(self):
        result = DispatcherService._detect_slash_command("/save crew My Plan")
        assert result is not None
        assert result["intent"] == "catalog_save"
        assert result["extracted_info"]["args"] == "My Plan"

    def test_save_crew_without_name(self):
        result = DispatcherService._detect_slash_command("/save crew")
        assert result is not None
        assert result["intent"] == "catalog_save"
        assert result["extracted_info"]["args"] == ""

    def test_run_crew(self):
        result = DispatcherService._detect_slash_command("/run crew")
        assert result is not None
        assert result["intent"] == "execute_crew"
        assert result["confidence"] == 1.0

    def test_schedule_crew(self):
        result = DispatcherService._detect_slash_command("/schedule crew")
        assert result is not None
        assert result["intent"] == "catalog_schedule"

    # --- Aliases that imply qualifier ---

    def test_plans_alias(self):
        result = DispatcherService._detect_slash_command("/plans")
        assert result is not None
        assert result["intent"] == "catalog_list"

    # --- /help (no qualifier needed) ---

    def test_help_command(self):
        result = DispatcherService._detect_slash_command("/help")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert result["confidence"] == 1.0
        assert result["source"] == "slash_command"

    # --- Invalid/unknown commands ---

    def test_unknown_command_returns_help_with_invalid_flag(self):
        result = DispatcherService._detect_slash_command("/unknown-command")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert result["confidence"] == 1.0
        assert result["source"] == "slash_command"
        assert result["extracted_info"]["invalid_command"] is True
        assert result["extracted_info"]["command"] == "/unknown-command"

    def test_invalid_command_foo(self):
        result = DispatcherService._detect_slash_command("/foo")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert result["extracted_info"]["invalid_command"] is True
        assert result["extracted_info"]["command"] == "/foo"
        assert result["extracted_info"]["args"] == ""

    def test_invalid_command_with_args(self):
        result = DispatcherService._detect_slash_command("/xyz bar")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert result["extracted_info"]["invalid_command"] is True
        assert result["extracted_info"]["command"] == "/xyz"
        assert result["extracted_info"]["args"] == "bar"

    # --- Edge cases ---

    def test_regular_message_returns_none(self):
        result = DispatcherService._detect_slash_command("regular message")
        assert result is None

    def test_empty_message_returns_none(self):
        result = DispatcherService._detect_slash_command("")
        assert result is None

    def test_command_case_insensitive(self):
        result = DispatcherService._detect_slash_command("/LIST crews")
        assert result is not None
        assert result["intent"] == "catalog_list"

    def test_command_with_leading_spaces(self):
        result = DispatcherService._detect_slash_command("  /list crews")
        assert result is not None
        assert result["intent"] == "catalog_list"

    @pytest.mark.asyncio
    async def test_slash_command_bypasses_llm(self):
        """Slash commands should return immediately without calling LLM."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
        ) as mock_completion:
            result = await svc.detect_intent("/list crews", "test-model")

        assert result["intent"] == "catalog_list"
        assert result["source"] == "slash_command"
        mock_completion.assert_not_awaited()


class TestFlowSlashCommandDetection:
    def test_list_flows(self):
        result = DispatcherService._detect_slash_command("/list flows")
        assert result is not None
        assert result["intent"] == "flow_list"
        assert result["extracted_info"]["args"] == ""

    def test_list_flow_singular(self):
        result = DispatcherService._detect_slash_command("/list flow")
        assert result is not None
        assert result["intent"] == "flow_list"
        assert result["extracted_info"]["args"] == ""

    def test_flows_alias(self):
        result = DispatcherService._detect_slash_command("/flows")
        assert result is not None
        assert result["intent"] == "flow_list"

    def test_load_flow_with_name(self):
        result = DispatcherService._detect_slash_command("/load flow my-flow")
        assert result is not None
        assert result["intent"] == "flow_load"
        assert result["extracted_info"]["args"] == "my-flow"

    def test_load_flow_without_name(self):
        result = DispatcherService._detect_slash_command("/load flow")
        assert result is not None
        assert result["intent"] == "flow_load"
        assert result["extracted_info"]["args"] == ""

    def test_save_flow_with_name(self):
        result = DispatcherService._detect_slash_command("/save flow My Flow")
        assert result is not None
        assert result["intent"] == "flow_save"
        assert result["extracted_info"]["args"] == "My Flow"

    def test_save_flow_without_name(self):
        result = DispatcherService._detect_slash_command("/save flow")
        assert result is not None
        assert result["intent"] == "flow_save"
        assert result["extracted_info"]["args"] == ""

    def test_run_flow_routes_to_execute_flow(self):
        """'/run flow' routes to execute_flow via FLOW_INTENT_MAP."""
        result = DispatcherService._detect_slash_command("/run flow")
        assert result is not None
        assert result["intent"] == "execute_flow"
        assert result["confidence"] == 1.0

    def test_bare_list_shows_help(self):
        result = DispatcherService._detect_slash_command("/list")
        assert result is not None
        assert result["intent"] == "catalog_help"

    def test_bare_load_with_name_shows_help(self):
        result = DispatcherService._detect_slash_command("/load my-plan")
        assert result is not None
        assert result["intent"] == "catalog_help"


class TestDeleteSlashCommandDetection:
    def test_bare_delete_shows_help(self):
        result = DispatcherService._detect_slash_command("/delete")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert result["extracted_info"]["command_help"].startswith("Usage:")
        assert "/delete crew" in result["extracted_info"]["command_help"]
        assert "/delete flow" in result["extracted_info"]["command_help"]

    def test_delete_with_unqualified_name_shows_help(self):
        result = DispatcherService._detect_slash_command("/delete some-name")
        assert result is not None
        assert result["intent"] == "catalog_help"
        assert "/delete crew" in result["extracted_info"]["command_help"]

    def test_delete_crew_with_name(self):
        result = DispatcherService._detect_slash_command("/delete crew my-crew")
        assert result is not None
        assert result["intent"] == "catalog_delete"
        assert result["confidence"] == 1.0
        assert result["source"] == "slash_command"
        assert result["extracted_info"]["args"] == "my-crew"
        assert result["suggested_tools"] == []

    def test_delete_crew_without_name(self):
        result = DispatcherService._detect_slash_command("/delete crew")
        assert result is not None
        assert result["intent"] == "catalog_delete"
        assert result["extracted_info"]["args"] == ""

    def test_delete_crews_plural(self):
        result = DispatcherService._detect_slash_command("/delete crews my-crew")
        assert result is not None
        assert result["intent"] == "catalog_delete"
        assert result["extracted_info"]["args"] == "my-crew"

    def test_delete_flow_with_name(self):
        result = DispatcherService._detect_slash_command("/delete flow my-flow")
        assert result is not None
        assert result["intent"] == "flow_delete"
        assert result["extracted_info"]["args"] == "my-flow"

    def test_delete_flow_without_name(self):
        result = DispatcherService._detect_slash_command("/delete flow")
        assert result is not None
        assert result["intent"] == "flow_delete"
        assert result["extracted_info"]["args"] == ""

    def test_delete_flows_plural(self):
        result = DispatcherService._detect_slash_command("/delete flows my-flow")
        assert result is not None
        assert result["intent"] == "flow_delete"
        assert result["extracted_info"]["args"] == "my-flow"

    def test_delete_case_insensitive(self):
        result = DispatcherService._detect_slash_command("/DELETE crew test")
        assert result is not None
        assert result["intent"] == "catalog_delete"
        assert result["extracted_info"]["args"] == "test"

    def test_delete_crew_multiword_name(self):
        result = DispatcherService._detect_slash_command(
            "/delete crew My Research Crew"
        )
        assert result is not None
        assert result["intent"] == "catalog_delete"
        assert result["extracted_info"]["args"] == "My Research Crew"

    def test_delete_flow_multiword_name(self):
        result = DispatcherService._detect_slash_command("/delete flow My Data Flow")
        assert result is not None
        assert result["intent"] == "flow_delete"
        assert result["extracted_info"]["args"] == "My Data Flow"


class TestCatalogHelpBranches:
    @pytest.mark.asyncio
    async def test_catalog_help_command_help_branch(self):
        """When extracted_info has command_help, show only the command-specific usage."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "catalog_help",
                "confidence": 1.0,
                "extracted_info": {
                    "command": "/list",
                    "args": "",
                    "command_help": "Usage: /list crews or /list flows",
                },
                "suggested_prompt": "/list",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="/list", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_help"
        assert gen["message"] == "Usage: /list crews or /list flows"

    @pytest.mark.asyncio
    async def test_catalog_help_invalid_command_prefix(self):
        """When extracted_info has invalid_command=True, show invalid prefix + full help."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "catalog_help",
                "confidence": 1.0,
                "extracted_info": {
                    "command": "/foobar",
                    "args": "",
                    "invalid_command": True,
                },
                "suggested_prompt": "/foobar",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="/foobar", model="m")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "catalog_help"
        assert gen["message"].startswith("Unknown command `/foobar`.")
        assert "/list crews" in gen["message"]
        assert "/help" in gen["message"]
