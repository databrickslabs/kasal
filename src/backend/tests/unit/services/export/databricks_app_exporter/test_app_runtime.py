"""DatabricksAppExporter: the exported agent's runtime, answer modes, safety controls, scoping and durable state."""

import re

import pytest

from .support import exported_files


class TestExportedAgentRuntime:
    """The exported agent: the Kasal runtime, execution settings, tracing and the conversation loop."""

    @pytest.mark.asyncio
    async def test_agent_runs_on_the_kasal_runtime_not_the_openai_sdk(
        self, exporter, crew_data
    ):
        """agent.py wraps Kasal's runtime behind ResponsesAgent.

        The crew classes come from the vendored runtime, NOT from crewai — an
        exported crew must run on the same engine Kasal runs, or the two drift
        (which they demonstrably did: deep mode once re-enabled a planner the
        crew had disabled). The OpenAI Agents SDK must still not leak in."""
        files = exported_files(await exporter.export(crew_data, {"runtime": "kasal"}))
        agent = files["agent_server/agent.py"]
        assert "crew.kickoff" in agent
        # The construction seam. agent.py imports the runtime through
        # runtime_binding, which resolves to the vendored Kasal runtime for a
        # Kasal bundle and to CrewAI for a CrewAI one — so the file itself no
        # longer names either.
        assert "from agent_server.runtime_binding import" in agent
        binding = files["agent_server/runtime_binding.py"]
        assert 'RUNTIME = "kasal"' in binding
        assert (
            "from agent_server.kasal_runtime.services.execution.runtime import"
            in binding
        )
        for banned in (
            "from crewai import",
            "databricks_openai",
            "openai-agents",
            "from agents",
            "McpServer",
        ):
            assert banned not in agent
        pyproject = files["pyproject.toml"]
        assert "openai-agents" not in pyproject and "databricks-openai" not in pyproject

    @pytest.mark.asyncio
    async def test_start_server_skips_version_tracking(self, exporter, crew_data):
        """Git-based version tracking is NOT enabled — with no git it makes a junk
        '<name>-no-git' LoggedModel and links traces to it. Traces flow to the
        experiment via autolog + @mlflow.trace instead."""
        start_server = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/start_server.py"
        ]
        # Not imported (only AgentServer) and explicitly documented as skipped.
        assert "from mlflow.genai.agent_server import AgentServer\n" in start_server
        assert "intentionally do NOT call" in start_server
        # OTel export + AgentServer are still wired.
        assert "setup_otel_logging()" in start_server
        assert "AgentServer(" in start_server

    @pytest.mark.asyncio
    async def test_execution_settings_default_sequential(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert 'PROCESS = "sequential"' in agent
        # The planner is gone: no PLANNING constant and no planning kwarg on Crew.
        assert not re.search(r"^PLANNING(_LLM)? = ", agent, re.M)
        assert not re.search(r"^\s*planning=", agent, re.M)
        assert "REASONING = False" in agent
        # Memory stays off until a Databricks-backed backend is wired (avoids
        # CrewAI's default OpenAI embedder/extraction).
        assert "MEMORY = False" in agent

    @pytest.mark.asyncio
    async def test_hierarchical_reasoning_honored_planning_ignored(
        self, exporter, crew_data
    ):
        crew = dict(
            crew_data,
            process="hierarchical",
            planning=True,
            planning_llm="databricks-claude-sonnet-4-5",
            reasoning=True,
            manager_llm="databricks-llama-4-maverick",
            memory=False,
        )
        agent = exported_files(await exporter.export(crew, {}))["agent_server/agent.py"]
        assert 'PROCESS = "hierarchical"' in agent
        # Kasal no longer models planning, so legacy planning/planning_llm keys on
        # the crew dict are ignored — the exported app has no planner at all.
        assert not re.search(r"^PLANNING(_LLM)? = ", agent, re.M)
        assert not re.search(r"^\s*planning=", agent, re.M)
        assert "REASONING = True" in agent
        assert "MANAGER_LLM = 'databricks-llama-4-maverick'" in agent
        assert "MEMORY = False" in agent
        # build_crew wires the hierarchical manager.
        assert "Process.hierarchical" in agent
        assert "manager_llm" in agent
        # Reasoning is driven by the answer mode (research/deep), not a static flag.
        assert 'reasoning=REASONING_ENABLED and mode in ("research", "deep")' in agent
        # No planner in ANY mode: deep mode used to re-enable it in build_crew even
        # though the exporter wrote a disabled flag, so exported apps planned when
        # Kasal did not. Assert the kwarg is gone and deep mode cannot revive it.
        assert not re.search(r"^\s*planning=", agent, re.M)
        assert "planning_on" not in agent

    @pytest.mark.asyncio
    async def test_kickoff_offloaded_to_thread(self, exporter, crew_data):
        """Sync work must run off the event loop (CrewAI refuses on a live loop)."""
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "import asyncio" in agent
        assert "asyncio.to_thread(" in agent
        assert "conversation.respond" in agent

    @pytest.mark.asyncio
    async def test_conversation_runs_configured_crew(self, exporter, crew_data):
        """The 'act' step runs the crew's CONFIGURED pipeline (like Kasal), not a
        fragile supervisor that delegates to a coworker ('coworker not found')."""
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "def _run_conversational" in agent
        assert "crew_runner=_run_conversational" in agent
        # Runs the predefined crew with the user's message as the input key.
        assert "_run_crew({INPUT_KEY: request_text})" in agent
        # The fragile supervisor+delegation wrapper is gone (per-agent
        # allow_delegation from the crew config may still legitimately appear).
        assert "_run_supervised" not in agent
        assert "_build_supervised_crew" not in agent
        assert "[supervisor, *workers" not in agent

    @pytest.mark.asyncio
    async def test_otel_uc_log_export_present(self, exporter, crew_data):
        """App ships OTel->Unity Catalog log export, wired at startup."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/otel.py" in files
        otel = files["agent_server/otel.py"]
        assert "OTEL_EXPORTER_OTLP_ENDPOINT" in otel and "otel_logs" in otel
        assert "OTLPLogExporter" in otel and "LoggingHandler" in otel
        # Started from start_server.py.
        start_server = files["agent_server/start_server.py"]
        assert "setup_otel_logging()" in start_server
        # The OTLP exporter dependency is shipped.
        assert "opentelemetry-exporter-otlp" in files["pyproject.toml"]

    @pytest.mark.asyncio
    async def test_every_turn_is_traced(self, exporter, crew_data):
        """Each conversation turn is traced (so gather-only turns write to MLflow)."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert "@mlflow.trace" in files["agent_server/conversation.py"]
        # Tracing setup is logged (not silent) so misconfig is visible in app logs.
        assert "traces will not be written" in files["agent_server/agent.py"]

    @pytest.mark.asyncio
    async def test_clarify_and_resume_loop(self, exporter, crew_data):
        """The conversation layer can ask a clarifying question and resume with
        prior context (multi-turn info-gathering)."""
        conv = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/conversation.py"
        ]
        # Classify -> gather asks ONE clarifying question instead of guessing.
        assert "def _classify" in conv and "def _gather" in conv
        assert "clarifying question" in conv
        # Recent history is passed so a follow-up resumes the goal.
        assert "history[-6:]" in conv

    @pytest.mark.asyncio
    async def test_gather_does_not_produce_deliverable(self, exporter, crew_data):
        """While clarifying, the assistant must ASK and stop — never generate the
        deliverable unprompted (the crew only runs after the user confirms)."""
        files = exported_files(await exporter.export(crew_data, {}))
        conv = files["agent_server/conversation.py"]
        # Gather is explicitly forbidden from drafting/producing the deliverable.
        assert "NEVER produce, generate, draft, or preview the deliverable" in conv
        assert "Do NOT generate, draft, or output any part of the" in conv
        # Chat mode likewise asks one question for vague deliverable requests.
        agent = files["agent_server/agent.py"]
        assert "short clarifying question and STOP" in agent

    @pytest.mark.asyncio
    async def test_conversation_layer_present(self, exporter, crew_data):
        """Every app ships the generic conversation layer and wires it to the crew."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/conversation.py" in files
        conv = files["agent_server/conversation.py"]
        # Single-pass router (no CrewAI Flow, which looped/re-entered in-server).
        assert "def respond" in conv and "def configure" in conv
        assert "def _classify" in conv and "def _gather" in conv
        assert "class ChatFlow" not in conv and "crewai.flow" not in conv
        agent = files["agent_server/agent.py"]
        assert "conversation.configure(" in agent
        assert "CREW_PURPOSE" in agent
        # Purpose is synthesized from the crew (here, the research task text).
        assert "Research" in agent


class TestDatabricksAppModes:
    """Answer modes (chat | research | deep): per-request depth selection, the
    fast/deep tool split, mode-driven reasoning/planning, and the chat runner."""

    @pytest.mark.asyncio
    async def test_mode_constants_and_extraction(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        settings = files["agent_server/answer_settings.py"]
        assert 'VALID_MODES = ("chat", "research", "deep")' in settings
        assert 'DEFAULT_MODE = os.environ.get("CREW_MODE", "research")' in settings
        assert 'FAST_MAX_ITER = int(os.environ.get("FAST_MAX_ITER", "5"))' in settings
        # The request's custom_inputs.mode selects the depth.
        assert "def extract_mode(request: ResponsesAgentRequest)" in settings
        assert 'ci.get("mode") in VALID_MODES' in settings
        assert "mode = extract_mode(request)" in files["agent_server/agent.py"]

    @pytest.mark.asyncio
    async def test_mode_drives_reasoning_and_never_planning(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        # Reasoning on in research + deep; there is no planner in any mode.
        assert 'reasoning=REASONING_ENABLED and mode in ("research", "deep")' in agent
        assert not re.search(r"^PLANNING(_LLM)? = ", agent, re.M)
        assert not re.search(r"^\s*planning=", agent, re.M)
        # Research mode caps tool-call loops for speed.
        assert 'min(cfg.get("max_iter", 25), FAST_MAX_ITER)' in agent

    @pytest.mark.asyncio
    async def test_reasoning_env_gated_and_off_for_local(self, exporter, crew_data):
        """CrewAI agent reasoning is env-toggleable and defaults OFF for local
        OpenAI-compatible models, which fail its structured StepObservation schema."""
        files = exported_files(await exporter.export(crew_data, {}))
        agent = files["agent_server/agent.py"]
        settings = files["agent_server/answer_settings.py"]
        assert (
            'REASONING_ENABLED = _env_flag("AGENT_REASONING", _REASONING_DEFAULT)'
            in settings
        )
        assert "return os.environ.get(name, default).strip().lower()" in settings
        assert (
            '_REASONING_DEFAULT = "false" if os.environ.get("LOCAL_LLM_BASE_URL")'
            in settings
        )
        # Reasoning is gated by the toggle AND the mode.
        assert 'reasoning=REASONING_ENABLED and mode in ("research", "deep")' in agent
        assert "AGENT_REASONING" in files[".env.example"]

    @pytest.mark.asyncio
    async def test_fast_deep_tool_split(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        settings = files["agent_server/answer_settings.py"]
        # Deep-only MCP tools are dropped in chat/research, kept in deep.
        assert "FAST_MODE_DISABLED_TOOLS" in settings
        assert '_env_names("FAST_MODE_DISABLED_TOOLS")' in settings
        assert 'os.environ.get(name, "").split(",")' in settings
        # Always-off tools are independent of mode.
        assert '_env_names("MCP_DISABLED_TOOLS")' in settings
        assert "disabled_mcp_tools(current_mode())" in files["agent_server/agent.py"]
        assert "FAST_MODE_DISABLED_TOOLS" in files[".env.example"]

    @pytest.mark.asyncio
    async def test_chat_mode_uses_single_agent_runner(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        # Chat mode answers with one agent (agent.kickoff), no crew, wired in.
        assert "def _run_chat(" in agent
        assert "chat_runner=_run_chat" in agent
        assert "agent.kickoff(request_text)" in agent
        conv = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/conversation.py"
        ]
        # The conversation layer routes chat mode straight to the chat runner.
        assert 'mode == "chat"' in conv and "chat_runner" in conv


class TestDatabricksAppControls:
    """Runtime safety controls: cooperative Stop, per-turn timeout, and the
    LLM/agent execution caps that bound token spend."""

    @pytest.mark.asyncio
    async def test_cancel_module_and_endpoint(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        # Thread-safe cancel registry shipped.
        assert "agent_server/cancel.py" in files
        cancel = files["agent_server/cancel.py"]
        assert "class CrewCancelled" in cancel
        assert "def request(" in cancel and "def is_cancelled(" in cancel
        # The server exposes a cancel endpoint that flags the conversation.
        server = files["agent_server/start_server.py"]
        assert "/cancel/{conversation_id}" in server
        assert "cancel.request(" in server

    @pytest.mark.asyncio
    async def test_cancel_wired_into_crew_callbacks(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        # Crew step/task callbacks abort cooperatively when cancellation is flagged.
        assert "step_callback" in agent and "task_callback" in agent
        assert "cancel.is_cancelled(conversation_id)" in agent
        assert "raise cancel.CrewCancelled(conversation_id)" in agent

    @pytest.mark.asyncio
    async def test_turn_timeout_and_llm_caps(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        agent = files["agent_server/agent.py"]
        # The per-call LLM timeout lives with the LLM it configures.
        assert (
            'LLM_REQUEST_TIMEOUT = int(os.environ.get("LLM_REQUEST_TIMEOUT", "300"))'
            in files["agent_server/llm_factory.py"]
        )
        assert (
            'CREW_TIMEOUT_SECONDS = int(os.environ.get("CREW_TIMEOUT_SECONDS", "600"))'
            in agent
        )
        assert (
            'AGENT_MAX_EXECUTION_TIME = int(os.environ.get("AGENT_MAX_EXECUTION_TIME", "0"))'
            in agent
        )
        # Whole-turn watchdog cancels the crew on expiry.
        assert "CREW_TIMEOUT_SECONDS" in agent and "asyncio.wait_for(" in agent
        # Documented for operators.
        for key in ("LLM_REQUEST_TIMEOUT", "CREW_TIMEOUT_SECONDS"):
            assert key in files["app.yaml"]
            assert key in files[".env.example"]

    @pytest.mark.asyncio
    async def test_inject_date_on_agents(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        # Both the crew agents and the chat agent get today's date injected.
        assert 'inject_date=cfg.get("inject_date", True)' in agent
        assert agent.count("inject_date=") >= 2

    @pytest.mark.asyncio
    async def test_live_progress_reporting(self, exporter, crew_data):
        """Ephemeral 'doing X' status is published per turn and exposed for the UI
        to poll, so the user sees activity while a turn runs."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/progress.py" in files
        assert "agent_server/crew_progress.py" in files
        # A CrewAI event-bus listener feeds the progress store.
        crew_progress = files["agent_server/crew_progress.py"]
        assert "BaseEventListener" in crew_progress and "event_bus" in crew_progress
        # The server exposes the poll endpoint the frontend reads.
        assert "/progress/{conversation_id}" in files["agent_server/start_server.py"]
        assert "export async function fetchProgress" in files["frontend/src/api.ts"]


class TestDatabricksAppScoping:
    """Domain scoping: out-of-scope requests are declined (chat) or routed to a
    decline (research/deep) instead of being answered off-topic."""

    @pytest.mark.asyncio
    async def test_chat_agent_scoped_to_domain(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "Stay strictly within this domain" in agent
        assert "politely decline anything outside it" in agent

    @pytest.mark.asyncio
    async def test_intake_declines_out_of_scope(self, exporter, crew_data):
        conv = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/conversation.py"
        ]
        # Classifier gains a DECLINE outcome; respond routes it to _decline.
        assert "def _decline(" in conv
        assert '"DECLINE"' in conv
        assert "OUTSIDE the crew's purpose" in conv
        assert 'decision == "DECLINE"' in conv


class TestDurableConversationState:
    """Phase-1 durability: every export must ship the state_store layer so
    conversation history, Stop flags, progress, and A2UI surfaces survive an
    app restart (Databricks Apps restart on every deploy/config change)."""

    @pytest.mark.asyncio
    async def test_state_store_shipped_and_wired(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/state_store.py" in files, "state_store not shipped"
        store = files["agent_server/state_store.py"]
        # Lakebase is Postgres 15+: non-owners get 42501 in `public`, and the
        # app's CAN_CONNECT_AND_CREATE grants database-level CREATE only — the
        # table must live in an app-created schema (observed in prod otel_logs).
        assert "CREATE SCHEMA IF NOT EXISTS" in store, "no dedicated-schema create"
        assert "agent_server" in store and "kasal_app_state" in store
        for module in ("cancel", "progress", "a2ui_store", "conversation"):
            assert (
                "state_store" in files[f"agent_server/{module}.py"]
            ), f"{module} not backed by state_store"

    @pytest.mark.asyncio
    async def test_conversation_recovery_endpoint(self, exporter, crew_data):
        """GET /conversations/{id} lets the UI restore a chat after a page
        reload or app restart (persisted messages + in-flight hint)."""
        start_server = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/start_server.py"
        ]
        assert '"/conversations/{conversation_id}"' in start_server
        assert "get_history" in start_server
        assert "in_flight" in start_server

    @pytest.mark.asyncio
    async def test_postgres_driver_is_permissive_pg8000(self, exporter, crew_data):
        """pg8000 (BSD) is the Lakebase driver — psycopg is LGPL and must not
        land in customer-exported apps as a dependency."""
        pyproject = exported_files(await exporter.export(crew_data, {}))[
            "pyproject.toml"
        ]
        assert '"pg8000' in pyproject, "pg8000 dependency missing"
        assert '"psycopg' not in pyproject, "psycopg must not be a dependency"

    @pytest.mark.asyncio
    async def test_dev_proxy_forwards_state_endpoints(self, exporter, crew_data):
        """The Vite dev proxy must forward every backend route the UI polls —
        /a2ui was missing (surface polling silently broken in local dev)."""
        vite = exported_files(await exporter.export(crew_data, {}))[
            "frontend/vite.config.ts"
        ]
        for route in ("/a2ui", "/conversations", "/progress", "/cancel"):
            assert f"'{route}'" in vite, f"dev proxy missing {route}"
