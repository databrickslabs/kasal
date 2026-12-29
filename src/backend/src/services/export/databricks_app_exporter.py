"""Databricks App exporter for CrewAI crews (template-driven).

Renders a CrewAI-adapted copy of Databricks' official agent-app template
(bundled under ``./templates/databricks_app``) into a deployable project:
MLflow ``AgentServer`` + ``ResponsesAgent``, ``app.yaml`` (``uv run start-app``),
``databricks.yml`` (DABs), ``pyproject.toml`` with script entrypoints,
``scripts/`` and ``.claude/skills``. The crew runs *behind* the ResponsesAgent
interface, reading ``config/agents.yaml`` + ``config/tasks.yaml`` at runtime.

The template files carry ``{{TOKEN}}`` placeholders; this exporter substitutes
them and appends the generated crew config so the output is deploy-ready. The
returned ``files`` list keeps the existing export contract (the router zips it).

This module assembles the export; each concern lives beside it:
``app_template`` renders the template tree, ``app_tokens`` derives values from
the crew, ``app_tools`` and ``app_mcp`` render its tools and MCP servers, and
``a2ui_vendor`` ships the shared generative-UI code.
"""

import json
from typing import Any, Dict, List, Mapping, NamedTuple, Optional

from src.services.execution.harnesses import active_harness
from src.services.execution.harnesses.binding import Capability, HarnessName

from . import app_tokens
from .a2ui_vendor import SHARED_A2UI_DIR as SHARED_A2UI_DIR
from .a2ui_vendor import SHARED_A2UI_FRONTEND_DIR as SHARED_A2UI_FRONTEND_DIR
from .a2ui_vendor import a2ui_frontend_files, a2ui_vendor_files
from .app_mcp import mcp_block
from .app_template import TEMPLATE_DIR as TEMPLATE_DIR
from .app_template import render_template_files
from .app_tools import bundle_tool_files, env_keys, extra_deps, tool_imports, tool_map
from .base_exporter import BaseExporter
from .runtime_vendor import kasal_runtime_files
from .yaml_generator import YAMLGenerator


def _can_export(name: "HarnessName") -> bool:
    """Whether a bundle can be produced for this harness, per its own binding.

    Asks the binding rather than keeping a second list here: the declaration is
    the answer, and two places to state it is how they stop agreeing.
    """
    try:
        from src.services.execution.harnesses import binding_for

        return binding_for(name).supports(Capability.EXPORT)
    except Exception:  # noqa: BLE001 — an unavailable harness simply cannot export
        return False


class _ToolTokens(NamedTuple):
    """The tool and MCP ``{{TOKEN}}``s, and the tools that could not be mapped."""

    tokens: Dict[str, str]
    #: Tools the crew uses that can't run standalone (Kasal-internal).
    unsupported_tools: List[str]


def _identity_tokens(
    crew_data: Mapping[str, Any], bundle_name: str, runtime_notice: Optional[str]
) -> Dict[str, str]:
    """Who the app is and what it is for, derived from the crew."""
    crew_name = str(crew_data.get("name", "crew"))
    agents = crew_data.get("agents", [])
    tasks = crew_data.get("tasks", [])
    display_name = crew_name.replace("_", " ").title()
    app_name = app_tokens.app_name(crew_name)
    return {
        "{{APP_NAME}}": app_name,
        "{{BUNDLE_NAME}}": bundle_name,
        "{{DISPLAY_NAME}}": display_name,
        # The same name as a JSON string literal, for the frontend's baked.json:
        # a crew named "Bob's crew" must not end the string it is baked into.
        "{{DISPLAY_NAME_JSON}}": json.dumps(display_name, ensure_ascii=False),
        # Empty when the configured harness is the one the bundle ships, so
        # an ordinary export reads exactly as it did before.
        "{{RUNTIME_NOTICE}}": (
            f"\n> **Note:** {runtime_notice}\n" if runtime_notice else ""
        ),
        "{{DESCRIPTION}}": (
            f"CrewAI crew '{display_name}' deployed as a Databricks App."
        ),
        "{{NAME}}": app_name,
        "{{INPUT_KEY}}": app_tokens.detect_input_key(agents, tasks),
        "{{CREW_PURPOSE}}": app_tokens.crew_purpose(display_name, tasks),
        # Optional bias for the A2UI composer's surface kind, sniffed from
        # the crew's purpose/task output specs (empty = composer decides).
        "{{A2UI_HINT}}": app_tokens.a2ui_hint(crew_data, tasks),
        # Crew-relevant example prompts for the UI empty state, derived from
        # THIS crew's tasks (crews are generated dynamically — no static
        # examples). JSON array literal; "[]" hides the suggestion row.
        "{{STARTER_PROMPTS_JSON}}": app_tokens.starter_prompts(tasks),
        # Workspace deck/quiz theme palettes (deliverable -> palette) from the
        # UIConfigurator, so the deployed app's themes match this workspace's
        # live chat. JSON object literal ("{}" = use the built-in themes only).
        "{{WORKSPACE_THEMES_JSON}}": json.dumps(
            crew_data.get("a2ui_themes") or {}, ensure_ascii=False
        ),
    }


def _tool_tokens(
    crew_data: Mapping[str, Any],
    tools: List[str],
    include_custom: bool,
    bundle_runtime: str,
) -> _ToolTokens:
    """The crew's tools and MCP servers, as the app's agent.py and pyproject read them."""
    mcp_servers = crew_data.get("mcp_servers", [])
    # Non-secret config per tool title (e.g. GenieTool space_id, Serper
    # n_results), so the deployed crew's tools are configured like Kasal's.
    rendered = tool_map(tools, crew_data.get("tool_configs", {}) or {}, include_custom)
    tokens = {
        "{{MCP_SERVERS}}": mcp_block(mcp_servers),
        "{{TOOL_IMPORTS}}": tool_imports(tools, include_custom),
        "{{TOOL_MAP}}": rendered.text,
        "{{EXTRA_DEPENDENCIES}}": extra_deps(
            tools,
            include_custom,
            has_mcp=bool(mcp_servers),
            runtime=bundle_runtime,
        ),
        "{{BUNDLE_RUNTIME}}": bundle_runtime,
        "{{ENV_TOOL_KEYS}}": env_keys(tools, mcp_servers),
    }
    return _ToolTokens(tokens, rendered.unsupported)


def _crew_settings_tokens(crew_data: Mapping[str, Any]) -> Dict[str, str]:
    """Crew execution settings (mirror Kasal's runtime)."""
    return {
        "{{PROCESS}}": crew_data.get("process") or "sequential",
        # No PLANNING / PLANNING_LLM substitution: Kasal removed the prose
        # planner, and the app template no longer references either placeholder
        # (it never passes `planning=` to Crew at all).
        "{{REASONING}}": "True" if crew_data.get("reasoning") else "False",
        "{{MANAGER_LLM}}": repr(crew_data.get("manager_llm") or None),
        # CrewAI's built-in memory embeds + extracts via OpenAI by default,
        # which fails on a Databricks-only app (OPENAI_API_KEY required). Keep
        # it OFF until the deploy wires a Databricks-backed memory backend
        # (Lakebase / Vector Search) so the app runs purely on Databricks.
        "{{MEMORY}}": "False",
    }


def _deploy_tokens(
    crew_data: Mapping[str, Any], options: Mapping[str, Any]
) -> Dict[str, str]:
    """Deploy-time env values written into app.yaml.

    Deploy-time selections (set by the one-click deploy) win; a plain download
    falls back to the workspace's configured catalog/schema/warehouse.
    """
    return {
        "{{EXPERIMENT_ID}}": options.get("experiment_id") or "",
        # The app creates this MLflow experiment UC-bound at startup.
        "{{MLFLOW_EXPERIMENT_NAME}}": options.get("mlflow_experiment_name") or "",
        "{{DATABRICKS_CATALOG}}": (
            options.get("databricks_catalog")
            or crew_data.get("databricks_catalog")
            or ""
        ),
        "{{DATABRICKS_SCHEMA}}": (
            options.get("databricks_schema") or crew_data.get("databricks_schema") or ""
        ),
        # Lakebase instance attached at deploy time (empty for plain export).
        "{{LAKEBASE_INSTANCE}}": options.get("lakebase_instance") or "",
        "{{LAKEBASE_DATABASE}}": "databricks_postgres",
        # SQL warehouse the app uses to provision its UC trace tables. Deploy
        # selection first, else the workspace's configured warehouse.
        "{{DATABRICKS_WAREHOUSE_ID}}": (
            options.get("databricks_warehouse_id")
            or crew_data.get("databricks_warehouse_id")
            or ""
        ),
    }


class DatabricksAppExporter(BaseExporter):
    """Export a crew as a Databricks App project (template-driven)."""

    def __init__(self) -> None:
        super().__init__()
        self.yaml_generator = YAMLGenerator()

    async def export(
        self, crew_data: Dict[str, Any], options: Dict[str, Any]
    ) -> Dict[str, Any]:
        crew_name = crew_data.get("name", "crew")
        agents = crew_data.get("agents", [])
        tasks = crew_data.get("tasks", [])
        include_custom_tools = options.get("include_custom_tools", True)
        include_obo = options.get("include_obo_auth", True)
        # Which agent runtime this bundle should run on. Defaults to Kasal's,
        # which ships no third-party framework — that is what makes an exported
        # app standalone. "crewai" puts CrewAI's Agent/Task/Crew on top of the
        # same vendored transport, for a spin-off team that would rather own a
        # mainstream framework than a copy of ours.
        requested_runtime = str(options.get("runtime") or "").strip().lower()

        # Which runtime the BUNDLE will run on, and whether that is the one this
        # workspace is configured for.
        #
        # The bundle vendors Kasal's runtime: it ships no agent framework, which
        # is what lets an exported app stand alone. So a workspace configured for
        # CrewAI still exports a Kasal-runtime app — correct, but silent until
        # now, and a crew tuned against CrewAI's executor can behave differently
        # once deployed. `Capability.EXPORT` has said this since the harness
        # landed; nothing read it.
        bundle_runtime, runtime_notice = self._bundle_runtime(requested_runtime)

        tools = self._get_unique_tools(agents, tasks)
        sanitized = self._sanitize_name(crew_name)
        tool_tokens = _tool_tokens(
            crew_data, tools, include_custom_tools, bundle_runtime
        )
        # Substituted in this order, so it is kept stable.
        tokens = {
            **_identity_tokens(crew_data, sanitized, runtime_notice),
            "{{MODEL_OVERRIDE}}": repr(options.get("model_override") or None),
            "{{ENABLE_OBO}}": "True" if include_obo else "False",
            **tool_tokens.tokens,
            **_crew_settings_tokens(crew_data),
            **_deploy_tokens(crew_data, options),
        }

        # 1. Render the bundled template tree with token substitution.
        files = await render_template_files(tokens)
        files.extend(await self._vendored_files(crew_data, bundle_runtime))
        # 2. Generated crew config (read at runtime by agent_server/agent.py).
        files.extend(self._config_files(agents, tasks, options))
        # 3. Bundle self-contained tool implementations the crew uses (e.g.
        #    PerplexityTool, GenieTool) under tools/ so they run in the app.
        if include_custom_tools:
            bundled = await bundle_tool_files(tools)
            if bundled:
                files.append(
                    {"path": "tools/__init__.py", "content": "", "type": "python"}
                )
                files.extend(bundled)

        return {
            "crew_id": str(crew_data.get("id", "")),
            "crew_name": crew_name,
            "export_format": "databricks_app",
            "files": files,
            "metadata": {
                "agents_count": len(agents),
                "tasks_count": len(tasks),
                "tools_count": len(tools),
                "sanitized_name": sanitized,
                "app_name": tokens["{{APP_NAME}}"],
                "bundle_name": sanitized,
                "include_obo_auth": include_obo,
                "input_key": tokens["{{INPUT_KEY}}"],
                # Tools the crew uses that can't run standalone (Kasal-internal);
                # attach these via MCP or add an implementation under tools/.
                "unsupported_tools": sorted(set(tool_tokens.unsupported_tools)),
                # The runtime the bundle runs on, and a note when the workspace
                # is configured for a different one.
                "bundle_runtime": bundle_runtime,
                **({"runtime_notice": runtime_notice} if runtime_notice else {}),
            },
            "generated_at": self._get_timestamp(),
            "size_bytes": sum(len(f["content"]) for f in files),
        }

    async def _vendored_files(
        self, crew_data: Dict[str, Any], bundle_runtime: str
    ) -> List[Dict[str, str]]:
        """The shared code every export carries verbatim."""
        # Vendor the shared A2UI composer + bake this workspace's resolved UI
        # config (catalog/directives/enabled) under agent_server/a2ui/ so the
        # deployed generative UI uses the SAME composer as live Kasal chat.
        files = await a2ui_vendor_files(crew_data)
        # Vendor the shared FRONTEND renderer verbatim under frontend/src/a2ui/
        # so the deployed UI draws surfaces with the SAME renderer as live chat.
        files.extend(await a2ui_frontend_files())
        # Vendor Kasal's agent runtime under agent_server/kasal_runtime/ so the
        # exported crew runs on the SAME engine Kasal runs, not a second one.
        # Read from live backend source at export time — see runtime_vendor.py.
        files.extend(await kasal_runtime_files(self.logger, runtime=bundle_runtime))
        return files

    def _config_files(
        self,
        agents: List[Dict[str, Any]],
        tasks: List[Dict[str, Any]],
        options: Dict[str, Any],
    ) -> List[Dict[str, str]]:
        """``config/agents.yaml`` + ``config/tasks.yaml``, read by agent.py at runtime."""
        include_comments = options.get("include_comments", True)
        return [
            {
                "path": "config/agents.yaml",
                "content": self.yaml_generator.generate_agents_yaml(
                    agents, model_override=None, include_comments=include_comments
                ),
                "type": "yaml",
            },
            {
                "path": "config/tasks.yaml",
                "content": self.yaml_generator.generate_tasks_yaml(
                    tasks,
                    agents,
                    include_comments=include_comments,
                    include_guardrails=True,
                ),
                "type": "yaml",
            },
        ]

    def _bundle_runtime(self, requested: str = "") -> tuple[str, Optional[str]]:
        """The runtime this bundle will run on, and a warning when it differs.

        Returns ``(runtime, notice)``. The notice is None when nothing surprising
        happened — the common case must read exactly as it did before.

        Order: an explicit ``runtime`` option wins, then the workspace's
        configured harness, then Kasal's. A harness that does not declare
        ``Capability.EXPORT`` falls back to Kasal with a notice rather than
        failing: the export produces a correct app either way, and refusing
        would take away a working capability to make a point.

        Never raises. An export must not fail because a harness lookup did.
        """
        default_runtime = HarnessName.KASAL.value
        exportable = {h.value for h in HarnessName if _can_export(h)}

        if requested:
            if requested in exportable:
                return requested, None
            return default_runtime, (
                f"'{requested}' is not a runtime this export can produce, so the "
                f"bundle runs Kasal's own. Available: {', '.join(sorted(exportable))}."
            )

        try:
            harness = active_harness()
        except Exception:  # noqa: BLE001 — telemetry must not fail an export
            self.logger.debug("Could not read the active harness for the export")
            return default_runtime, None

        if harness.supports(Capability.EXPORT):
            return harness.name.value, None
        return default_runtime, (
            f"This app runs Kasal's own runtime. Your workspace is configured for "
            f"the {harness.name.value} harness, which cannot be exported. "
            f"Behaviour may differ from the runs you tested here."
        )
