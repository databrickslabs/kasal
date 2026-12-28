"""DatabricksAppExporter: how the exported app builds its LLM, and its tools and guardrails."""

import ast
import pathlib

import pytest
import yaml

from .support import assert_temperature_rules, exported_files, genie_crew


class TestExportedLLMRouting:
    """How the exported app builds its LLM: the Responses route, temperature rules, auth and the vendored transport."""

    def test_responses_models_use_responses_api(self, llm_factory):
        """Every documented Databricks OpenAI endpoint routes through Responses."""
        uses_responses = llm_factory._uses_responses_api

        supported = {
            "databricks-gpt-6-1-sol",
            "databricks-gpt-6-1-terra",
            "databricks-gpt-6-astra",
            "databricks-gpt-5-6-sol",
            "databricks-gpt-5-6-terra",
            "databricks-gpt-5-6-luna",
            "databricks-gpt-5-5-pro",
            "databricks-gpt-5-5",
            "databricks-gpt-5-4",
            "databricks-gpt-5-4-mini",
            "databricks-gpt-5-4-nano",
            "databricks-gpt-5-3-codex",
            "databricks-gpt-5-2",
            "databricks-gpt-5-1",
        }
        assert all(uses_responses(model) for model in supported)
        assert uses_responses("databricks/databricks-gpt-6-astra")
        assert not uses_responses("databricks-gpt-oss-120b")
        assert not uses_responses("databricks-gpt-5")  # retired 2026-12-11
        assert not uses_responses("custom-gpt-5-endpoint")
        assert 'api="responses"' in pathlib.Path(llm_factory.__file__).read_text()

    def test_temperature_dropped_for_rejecting_models(self, llm_factory):
        """Models whose Databricks endpoint 400s on `temperature` (Claude Opus 4.7+,
        Fable 5, GPT-5) must not have it sent. Regression for the deployed export
        failing with: "Model us.anthropic.claude-opus-4-8 does not support the
        temperature parameter." The rendered app's own helper must behave like
        Kasal's model_rejects_temperature, and _make_llm must never set the param
        for a rejecting model.

        Omission is now the ENTIRE mechanism. `additional_drop_params` was a
        litellm knob, needed only because litellm's DatabricksConfig re-added
        temperature behind our back; the vendored transport sends exactly the
        params it is given, so there is nothing to drop and nothing to fight."""
        agent = pathlib.Path(llm_factory.__file__).read_text()

        # _make_llm only sets temperature behind the reject check.
        assert "_model_rejects_temperature" in agent
        assert "if not _model_rejects_temperature(endpoint):" in agent
        assert 'kwargs["temperature"] = temperature' in agent
        assert 'kwargs["additional_drop_params"]' not in agent, (
            "additional_drop_params is a litellm knob; the transport has no "
            "drop-params safety net and never reads it"
        )

        # The helper reads the VENDORED capability registry rather than a second
        # hand-maintained list — that duplication is what let claude-opus-5 and
        # then claude-sonnet-5 slip through, each 400ing every request while
        # silently falling back to another model. The rendered bundle ships that
        # registry, so the helper runs here exactly as it does in the app.
        assert "kasal_runtime.core.llm.model_capabilities" in agent, (
            "the exported helper must read the vendored registry, not keep its "
            "own list of model names"
        )
        assert_temperature_rules(llm_factory._model_rejects_temperature, agent)

    @pytest.mark.asyncio
    async def test_llm_passes_explicit_databricks_auth(self, exporter, crew_data):
        """_make_llm must pass an explicit base_url + api_key: the Apps runtime
        does not export Databricks credentials into the environment, so an LLM
        built without them authenticates as nobody."""
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/llm_factory.py"
        ]
        assert "def _databricks_host_token" in agent
        assert '"base_url"' in agent and '"api_key"' in agent
        # AI Gateway-aware base for the chat-completions route.
        assert "ai-gateway/mlflow/v1" in agent and "serving-endpoints" in agent
        # Apps rotate credentials mid-run; the LLM must be able to fetch a fresh one.
        assert '"token_provider"' in agent

    @pytest.mark.asyncio
    async def test_databricks_llm_runs_on_the_vendored_transport(
        self, exporter, crew_data
    ):
        """Every LLM path goes through Kasal's transport, not CrewAI/LiteLLM."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/databricks_llm.py" in files, "DatabricksLLM not shipped"
        handler = files["agent_server/databricks_llm.py"]
        assert (
            "from agent_server.kasal_runtime.core.llm.transport import" in handler
        ), "DatabricksLLM must subclass the vendored transport"

        factory = files["agent_server/llm_factory.py"]
        assert "from agent_server.databricks_llm import DatabricksLLM" in factory
        assert "return DatabricksLLM(**kwargs)" in factory
        # No LLM path may still come from crewai.
        agent = files["agent_server/agent.py"]
        assert "from crewai import LLM" not in agent
        assert "from crewai" not in factory
        assert "crewai.llms.providers" not in agent

        codex = files["agent_server/databricks_responses_llm.py"]
        assert "from crewai" not in codex, "codex handler still imports crewai"
        assert "from agent_server.kasal_runtime.core.llm.transport import" in codex

    @pytest.mark.asyncio
    async def test_databricks_llm_keeps_the_explicit_call_signature(
        self, exporter, crew_data
    ):
        """``runtime/executor.call_llm`` passes only the kwargs the signature
        declares. Under ``*args, **kwargs`` it sees just ``messages`` and
        silently drops ``tools`` — the agent still answers, but never calls a
        tool. Assert the parameters are spelled out."""
        handler = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/databricks_llm.py"
        ]
        tree = ast.parse(handler)
        cls = next(
            n
            for n in tree.body
            if isinstance(n, ast.ClassDef) and n.name == "DatabricksLLM"
        )
        for method in ("call", "acall"):
            fn = next(
                n
                for n in cls.body
                if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                and n.name == method
            )
            params = {a.arg for a in fn.args.args}
            assert {
                "messages",
                "tools",
                "available_functions",
                "from_task",
                "from_agent",
            } <= params, f"DatabricksLLM.{method} would drop tools: {sorted(params)}"
            assert fn.args.kwarg is None, f"{method} must not use **kwargs"


class TestExportedToolsAndGuardrails:
    """Tools and guardrails in the export: the tool map, bundled tools, baked config and the guardrail plan."""

    @pytest.mark.asyncio
    async def test_tools_appear_in_config_and_tool_map(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        agents_cfg = yaml.safe_load(files["config/agents.yaml"])
        assert agents_cfg["researcher"]["tools"] == ["SerperDevTool"]
        # The exported (single-tenant) app passes its own env key explicitly;
        # the Kasal tool itself never reads the environment.
        assert (
            '"SerperDevTool": lambda: SerperDevTool('
            'api_key=os.environ.get("SERPER_API_KEY"))'
        ) in files["agent_server/agent.py"]

    @pytest.mark.asyncio
    async def test_extra_dependencies_added_for_tools(self, exporter):
        crew = {
            "id": "1",
            "name": "Scraper",
            "agents": [
                {
                    "id": "a1",
                    "name": "Scraper",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "llm": "databricks-llama-4-maverick",
                    "tools": ["ScrapeWebsiteTool"],
                }
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "T",
                    "description": "d",
                    "expected_output": "o",
                    "agent_id": "a1",
                }
            ],
        }
        files = exported_files(await exporter.export(crew, {}))
        # Kasal's ScrapeWebsiteTool extracts text with an html.parser subclass,
        # so scraping needs no third-party parser at all. beautifulsoup4 was a
        # crewai_tools requirement and left with it.
        assert "beautifulsoup4" not in files["pyproject.toml"]
        # The tool still ships, and comes from the vendored runtime.
        assert (
            "agent_server/kasal_runtime/services/tools/scrape_website.py" in files
        ), "the scraper implementation is not shipped"
        assert (
            "from agent_server.kasal_runtime.services.tools.scrape_website import"
            in files["agent_server/agent.py"]
        )

    @pytest.mark.asyncio
    async def test_bundled_tool_emitted_when_requested(self, exporter):
        crew = genie_crew()
        with_tools = exported_files(
            await exporter.export(crew, {"include_custom_tools": True})
        )
        # GenieTool ships as a self-contained module under tools/ (no Kasal deps).
        assert "tools/genie_tool.py" in with_tools
        assert "tools/__init__.py" in with_tools
        genie_src = with_tools["tools/genie_tool.py"]
        assert "class GenieTool" in genie_src
        assert "from src." not in genie_src  # must be standalone
        agent_py = with_tools["agent_server/agent.py"]
        assert "from tools.genie_tool import GenieTool" in agent_py
        # TOOL_MAP keyed by the title the crew's agents.yaml carries.
        assert '"GenieTool": lambda: GenieTool(' in agent_py

        without = exported_files(
            await exporter.export(crew, {"include_custom_tools": False})
        )
        assert "tools/genie_tool.py" not in without

    @pytest.mark.asyncio
    async def test_genie_space_id_baked_from_config(self, exporter):
        crew = genie_crew(tool_configs={"GenieTool": {"space_id": "abc123"}})
        agent_py = exported_files(await exporter.export(crew, {}))[
            "agent_server/agent.py"
        ]
        # space_id from config is baked as the default, with env override.
        assert "GENIE_SPACE_ID" in agent_py
        assert "'abc123'" in agent_py or '"abc123"' in agent_py

    @pytest.mark.asyncio
    async def test_tool_config_baked_into_factory(self, exporter):
        crew = genie_crew()
        crew["agents"][0]["tools"] = ["SerperDevTool"]
        crew["tool_configs"] = {
            "SerperDevTool": {
                "n_results": 7,
                "country": "fr",
                "serper_api_key": "SECRET",  # must NOT be baked
            }
        }
        agent_py = exported_files(await exporter.export(crew, {}))[
            "agent_server/agent.py"
        ]
        assert '"SerperDevTool": lambda: SerperDevTool(' in agent_py
        assert "'n_results': 7" in agent_py
        assert "'country': 'fr'" in agent_py
        assert "SECRET" not in agent_py  # secrets are stripped

    @pytest.mark.asyncio
    async def test_unsupported_tool_flagged_not_called(self, exporter):
        crew = genie_crew()
        crew["agents"][0]["tools"] = ["Power BI Comprehensive Analysis Tool"]
        result = await exporter.export(crew, {})
        agent_py = exported_files(result)["agent_server/agent.py"]
        # Flagged as a comment, never emitted as a runtime call that NameErrors.
        assert "unsupported standalone" in agent_py
        assert (
            "Power BI Comprehensive Analysis Tool"
            in result["metadata"]["unsupported_tools"]
        )

    @pytest.mark.asyncio
    async def test_llm_guardrail_from_plan(self, exporter):
        """An LLM guardrail is written into the editable plan (tasks.yaml), not
        hardcoded in app code; the runtime reproduces it from the task's config."""
        crew = genie_crew()
        crew["agents"][0]["tools"] = []
        crew["tasks"][0]["llm_guardrail"] = {
            "description": "Output must cite at least one source",
            "llm_model": "databricks-llama-4-maverick",
        }
        files = exported_files(await exporter.export(crew, {}))
        tasks_cfg = yaml.safe_load(files["config/tasks.yaml"])
        assert (
            tasks_cfg["answer"]["guardrail"] == "Output must cite at least one source"
        )
        agent_py = files["agent_server/agent.py"]
        # Runtime reads the guardrail FROM the plan config and builds an LLMGuardrail.
        assert "def _make_task_guardrail(cfg" in agent_py
        assert 'cfg.get("guardrail")' in agent_py
        assert "LLMGuardrail(" in agent_py
        # Nothing is baked into app code anymore.
        assert "TASK_GUARDRAILS" not in agent_py

    @pytest.mark.asyncio
    async def test_code_guardrail_omitted_from_plan(self, exporter):
        """Code/factory guardrails can't run standalone, so they are omitted from
        the plan (no guardrail) rather than hardcoded or flagged in the app."""
        crew = genie_crew()
        crew["agents"][0]["tools"] = []
        crew["tasks"][0]["guardrail"] = {"type": "word_count", "max": 500}
        tasks_cfg = yaml.safe_load(
            exported_files(await exporter.export(crew, {}))["config/tasks.yaml"]
        )
        assert "guardrail" not in tasks_cfg["answer"]

    @pytest.mark.asyncio
    async def test_no_guardrail_in_plan(self, exporter):
        """A task with no configured guardrail gets none — no guardrail key in the
        plan and no baked map in the app."""
        crew = genie_crew()
        crew["agents"][0]["tools"] = []
        files = exported_files(await exporter.export(crew, {}))
        tasks_cfg = yaml.safe_load(files["config/tasks.yaml"])
        assert "guardrail" not in tasks_cfg["answer"]
        assert "TASK_GUARDRAILS" not in files["agent_server/agent.py"]
