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
"""

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiofiles

from src.services.execution.harnesses import active_harness
from src.services.execution.harnesses.binding import Capability, HarnessName

from .base_exporter import BaseExporter
from .runtime_vendor import kasal_runtime_files, rewrite_import_root
from .secret_hints import SECRET_KEY_HINTS as _SECRET_KEY_HINTS
from .yaml_generator import YAMLGenerator

#: The CrewAI version a CrewAI bundle pins, EXACTLY as the platform pins it in
#: ``src/backend/pyproject.toml``. An exported app that resolves a different
#: version is no longer the app that was tested here, and this bundle ships no
#: uv.lock to stop it drifting — the pin is the whole guarantee. A test asserts
#: the two stay equal.
_CREWAI_PIN = "1.15.54"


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


TEMPLATE_DIR = Path(__file__).parent / "templates" / "databricks_app"
# The ONE portable A2UI composer (stdlib-only), shared with the live app and
# vendored verbatim into every export so generative UI never forks into a second
# implementation. ``parent.parent`` is ``src/backend/src/services``.
SHARED_A2UI_DIR = Path(__file__).parent.parent / "a2ui"
# The shared frontend A2UI renderer (self-contained React+TS module), vendored
# verbatim into the export so the deployed UI draws surfaces with the SAME renderer
# as Kasal chat. It lives IN the template tree (not the frontend source) so it
# ships with the backend and an export from the DEPLOYED app — which does NOT ship
# the frontend source — still gets it. The canonical source is
# ``src/frontend/src/services/a2ui``; this committed copy is kept in sync by a test
# (test_a2ui_frontend_vendor_in_sync). See _a2ui_frontend_files().
SHARED_A2UI_FRONTEND_DIR = TEMPLATE_DIR / "frontend" / "src" / "a2ui"
# Standalone tool implementations bundled into the app (no Kasal `src.*` deps).
BUNDLED_TOOLS_DIR = Path(__file__).parent / "templates" / "_app_bundled_tools"
# Kasal's runtime tool implementations (some are self-contained). Flat since
# tools moved to services — there is no custom/ subdirectory any more.
CUSTOM_TOOLS_DIR = Path(__file__).parent.parent / "tools"

# Tools we can faithfully reproduce inside a standalone Databricks App, keyed by
# the tool's Kasal title (what `config/agents.yaml` carries). Each spec declares:
#   import      — import line for the tool class
#   class       — the class name to instantiate
#   config_keys — non-secret config keys baked into the factory from the crew's
#                 tool config (api keys/secrets are NEVER baked; they come via env)
#   env         — env vars the tool needs (surfaced in `.env.example` + app.yaml)
#   deps        — extra pip deps beyond the template's base set
#   bundle      — (filename, source) self-contained impl to ship under `tools/`;
#                 source is "bundled" (BUNDLED_TOOLS_DIR) or "custom" (CUSTOM_TOOLS_DIR)
#   special     — custom factory builder key (e.g. "genie")
#   api_key_env — the env var the EXPORTED app passes as the tool's ``api_key``.
#                 Kasal's tools never read keys from the environment themselves
#                 (one Kasal process serves many workspaces); a standalone app
#                 is single-tenant, so its own env is the right source there.
_BUNDLEABLE_TOOLS: Dict[str, Dict[str, Any]] = {
    # These three used to map onto crewai_tools (SerperDevTool, ScrapeWebsiteTool,
    # DallETool) because the exported app could not ship a Kasal BaseTool. It
    # ships the whole runtime now, so they point at KASAL'S OWN implementations,
    # vendored under agent_server/kasal_runtime/ — the exported crew searches and
    # scrapes with exactly the code live Kasal uses, not a lookalike whose
    # behaviour is another library's to change.
    "SerperDevTool": {
        "import": (
            "from agent_server.kasal_runtime.services.tools.serper_search import "
            "SerperDevTool"
        ),
        "class": "SerperDevTool",
        "config_keys": ["n_results", "country", "locale", "location", "search_type"],
        "env": ["SERPER_API_KEY"],
        "api_key_env": "SERPER_API_KEY",
    },
    "ScrapeWebsiteTool": {
        "import": (
            "from agent_server.kasal_runtime.services.tools.scrape_website import "
            "ScrapeWebsiteTool"
        ),
        "class": "ScrapeWebsiteTool",
        "config_keys": ["website_url"],
        # No beautifulsoup4: Kasal's scraper extracts text with an html.parser
        # subclass, so this tool is stdlib-only.
    },
    "Image Generation Tool": {
        "import": (
            "from agent_server.kasal_runtime.services.tools.image_generation import "
            "ImageGenerationTool"
        ),
        "class": "ImageGenerationTool",
        "config_keys": ["model", "size", "quality", "n"],
        "env": ["OPENAI_API_KEY"],
        "api_key_env": "OPENAI_API_KEY",
    },
    "PerplexityTool": {
        "import": "from tools.perplexity_tool import PerplexitySearchTool",
        "class": "PerplexitySearchTool",
        "config_keys": [
            "model",
            "max_tokens",
            "temperature",
            "top_p",
            "top_k",
            "presence_penalty",
            "frequency_penalty",
            "search_recency_filter",
            "search_domain_filter",
            "return_images",
            "return_related_questions",
            "web_search_options",
        ],
        "env": ["PERPLEXITY_API_KEY"],
        "api_key_env": "PERPLEXITY_API_KEY",
        "deps": ['"requests>=2.31.0"'],
        "bundle": ("perplexity_tool.py", "custom"),
    },
    "GenieTool": {
        "import": "from tools.genie_tool import GenieTool",
        "class": "GenieTool",
        # space_id is baked as the default; GENIE_SPACE_ID env overrides it.
        "config_keys": ["max_result_rows"],
        "env": ["GENIE_SPACE_ID"],
        "bundle": ("genie_tool.py", "bundled"),
        "special": "genie",
    },
}

# Class-name aliases that may appear instead of the canonical Kasal title.
_TOOL_ALIASES = {
    "DallETool": "Image Generation Tool",
    "Dall-E Tool": "Image Generation Tool",  # crews saved before the rename
    "GmailTool": "Gmail",
}

# Config keys that look like secrets are never baked into the export — the
# deployed app reads them from env vars / OBO instead. ``_SECRET_KEY_HINTS`` is
# imported at the top from the shared ``secret_hints`` single source of truth.

# OS/editor junk that must never be emitted into the exported project (and which
# would crash the UTF-8 template read if walked).
_SKIP_FILES = {".DS_Store", "Thumbs.db", ".pyc", "CLAUDE.md"}

_EXT_TYPE = {
    ".py": "python",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".md": "markdown",
    ".toml": "toml",
    ".json": "json",
    ".txt": "text",
}

#: URL path prefixes of Databricks-managed MCP servers: the workspace MCP
#: endpoints and the Unity Gateway MCP services (Genie One's GA home among them).
_DATABRICKS_MCP_PREFIXES = ("/api/2.0/mcp/", "/ai-gateway/mcp-services/")


def _databricks_mcp_path(url: str) -> Optional[str]:
    """The host-relative path of a Databricks-managed MCP URL, else None.

    The exported app gives a relative URL the app's Databricks identity and an
    absolute one its own ``<NAME>_MCP_TOKEN`` (``agent_server/agent.py``).
    """
    for prefix in _DATABRICKS_MCP_PREFIXES:
        if prefix in url:
            return prefix + url.split(prefix, 1)[1]
    return None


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
        mcp_servers = crew_data.get("mcp_servers", [])
        # Non-secret config per tool title (e.g. GenieTool space_id, Serper
        # n_results), so the deployed crew's tools are configured like Kasal's.
        tool_configs = crew_data.get("tool_configs", {}) or {}
        # Tools referenced by the crew that can't run standalone — populated by
        # _tool_map and surfaced in metadata so they're never silently dropped.
        self._unsupported_tools: List[str] = []

        include_custom_tools = options.get("include_custom_tools", True)
        include_obo = options.get("include_obo_auth", True)
        include_comments = options.get("include_comments", True)
        model_override = options.get("model_override") or None
        # Which agent runtime this bundle should run on. Defaults to Kasal's,
        # which ships no third-party framework — that is what makes an exported
        # app standalone. "crewai" puts CrewAI's Agent/Task/Crew on top of the
        # same vendored transport, for a spin-off team that would rather own a
        # mainstream framework than a copy of ours.
        requested_runtime = str(options.get("runtime") or "").strip().lower()

        # Deploy-time selections (set by the one-click deploy); fall back to the
        # workspace's configured catalog/schema for plain downloads.
        experiment_id = options.get("experiment_id") or ""
        catalog = (
            options.get("databricks_catalog")
            or crew_data.get("databricks_catalog")
            or ""
        )
        schema = (
            options.get("databricks_schema") or crew_data.get("databricks_schema") or ""
        )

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
        app_name = self._app_name(crew_name)
        bundle_name = sanitized
        display_name = crew_name.replace("_", " ").title()
        input_key = self._detect_input_key(agents, tasks)

        tokens = {
            "{{APP_NAME}}": app_name,
            "{{BUNDLE_NAME}}": bundle_name,
            "{{DISPLAY_NAME}}": display_name,
            # Empty when the configured harness is the one the bundle ships, so
            # an ordinary export reads exactly as it did before.
            "{{RUNTIME_NOTICE}}": (
                f"\n> **Note:** {runtime_notice}\n" if runtime_notice else ""
            ),
            "{{DESCRIPTION}}": (
                f"CrewAI crew '{display_name}' deployed as a Databricks App."
            ),
            "{{NAME}}": app_name,
            "{{INPUT_KEY}}": input_key,
            "{{CREW_PURPOSE}}": self._crew_purpose(display_name, tasks),
            # Optional bias for the A2UI composer's surface kind, sniffed from
            # the crew's purpose/task output specs (empty = composer decides).
            "{{A2UI_HINT}}": self._a2ui_hint(crew_data, tasks),
            # Crew-relevant example prompts for the UI empty state, derived from
            # THIS crew's tasks (crews are generated dynamically — no static
            # examples). JSON array literal; "[]" hides the suggestion row.
            "{{STARTER_PROMPTS_JSON}}": self._starter_prompts(crew_data, tasks),
            # Workspace deck/quiz theme palettes (deliverable -> palette) from the
            # UIConfigurator, so the deployed app's themes match this workspace's
            # live chat. JSON object literal ("{}" = use the built-in themes only).
            "{{WORKSPACE_THEMES_JSON}}": json.dumps(
                crew_data.get("a2ui_themes") or {}, ensure_ascii=False
            ),
            "{{MODEL_OVERRIDE}}": repr(model_override),
            "{{ENABLE_OBO}}": "True" if include_obo else "False",
            "{{MCP_SERVERS}}": self._mcp_block(mcp_servers),
            "{{TOOL_IMPORTS}}": self._tool_imports(tools, include_custom_tools),
            "{{TOOL_MAP}}": self._tool_map(tools, tool_configs, include_custom_tools),
            "{{EXTRA_DEPENDENCIES}}": self._extra_deps(
                tools,
                include_custom_tools,
                has_mcp=bool(mcp_servers),
                runtime=bundle_runtime,
            ),
            "{{BUNDLE_RUNTIME}}": bundle_runtime,
            "{{ENV_TOOL_KEYS}}": self._env_keys(tools, mcp_servers),
            # Crew execution settings (mirror Kasal's runtime).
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
            # Deploy-time env values written into app.yaml.
            "{{EXPERIMENT_ID}}": experiment_id,
            # The app creates this MLflow experiment UC-bound at startup.
            "{{MLFLOW_EXPERIMENT_NAME}}": options.get("mlflow_experiment_name") or "",
            "{{DATABRICKS_CATALOG}}": catalog,
            "{{DATABRICKS_SCHEMA}}": schema,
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

        files: List[Dict[str, str]] = []

        # 1. Render the bundled template tree with token substitution.
        for path in sorted(TEMPLATE_DIR.rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(TEMPLATE_DIR).as_posix()
            # A `*.template` file is emitted with its `.template` suffix stripped.
            # In particular the project manifests ship as `app.yaml.template`,
            # `databricks.yml.template` and `pyproject.toml.template`, NOT under
            # their literal names: the Databricks Marketplace resolver recursively
            # scans a listing's source tree for app/bundle manifests, and a nested
            # placeholder manifest (full of {{TOKEN}}s) makes it stall for 30s
            # (DEADLINE_EXCEEDED). Storing them as `.template` hides them from that
            # scan while the exported project still gets the real filenames.
            out_rel = rel[: -len(".template")] if rel.endswith(".template") else rel
            # Skip OS/editor junk, Python caches, and frontend deps/build artifacts
            # (node_modules/dist/...) so they're never templated or shipped — they'd
            # bloat the export and could crash the UTF-8 read.
            parts = set(rel.split("/"))
            if (
                path.name in _SKIP_FILES
                or "__pycache__" in parts
                or parts & {"node_modules", "dist", ".vite", "build", ".turbo"}
                # The vendored A2UI frontend is emitted VERBATIM by
                # _a2ui_frontend_files() (no token substitution — TS must not have
                # {{...}} tokens rewritten). Skip it here to avoid a double emission.
                or rel.startswith("frontend/src/a2ui/")
            ):
                continue
            try:
                async with aiofiles.open(path, "r", encoding="utf-8") as f:
                    content = await f.read()
            except (UnicodeDecodeError, ValueError):
                # Non-text/binary file (e.g. .DS_Store, an image) — can't be
                # templated, so leave it out rather than crashing the export.
                self.logger.warning(f"Skipping non-text template file: {rel}")
                continue
            for token, value in tokens.items():
                content = content.replace(token, value)
            files.append(
                {"path": out_rel, "content": content, "type": self._ftype(out_rel)}
            )

        # 1b. Vendor the shared A2UI composer + bake this workspace's resolved UI
        #     config (catalog/directives/enabled) under agent_server/a2ui/ so the
        #     deployed generative UI uses the SAME composer as live Kasal chat.
        files.extend(await self._a2ui_vendor_files(crew_data))

        # 1c. Vendor the shared FRONTEND renderer verbatim under frontend/src/a2ui/
        #     so the deployed UI draws surfaces with the SAME renderer as live chat.
        files.extend(await self._a2ui_frontend_files())

        # 1d. Vendor Kasal's agent runtime under agent_server/kasal_runtime/ so the
        #     exported crew runs on the SAME engine Kasal runs, not a second one.
        #     Read from live backend source at export time — see runtime_vendor.py.
        files.extend(await kasal_runtime_files(self.logger, runtime=bundle_runtime))

        # 2. Generated crew config (read at runtime by agent_server/agent.py).
        files.append(
            {
                "path": "config/agents.yaml",
                "content": self.yaml_generator.generate_agents_yaml(
                    agents, model_override=None, include_comments=include_comments
                ),
                "type": "yaml",
            }
        )
        files.append(
            {
                "path": "config/tasks.yaml",
                "content": self.yaml_generator.generate_tasks_yaml(
                    tasks,
                    agents,
                    include_comments=include_comments,
                    include_guardrails=True,
                ),
                "type": "yaml",
            }
        )

        # 3. Bundle self-contained tool implementations the crew uses (e.g.
        #    PerplexityTool, GenieTool) under tools/ so they run in the app.
        if include_custom_tools:
            bundled = await self._bundle_tool_files(tools)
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
                "app_name": app_name,
                "bundle_name": bundle_name,
                "include_obo_auth": include_obo,
                "input_key": input_key,
                # Tools the crew uses that can't run standalone (Kasal-internal);
                # attach these via MCP or add an implementation under tools/.
                "unsupported_tools": sorted(set(self._unsupported_tools)),
                # The runtime the bundle runs on, and a note when the workspace
                # is configured for a different one.
                "bundle_runtime": bundle_runtime,
                **({"runtime_notice": runtime_notice} if runtime_notice else {}),
            },
            "generated_at": self._get_timestamp(),
            "size_bytes": sum(len(f["content"]) for f in files),
        }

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

    # ── Token builders ─────────────────────────────────────────────────

    def _app_name(self, crew_name: str) -> str:
        """Databricks App name: lowercase, hyphenated, 2-30 chars, no edge hyphens."""
        slug = re.sub(r"[^a-z0-9]+", "-", crew_name.lower()).strip("-")
        if not slug or not slug[0].isalpha():
            slug = f"agent-{slug}".strip("-")
        slug = slug[:30].strip("-")
        return slug or "agent-crew"

    def _detect_input_key(
        self, agents: List[Dict[str, Any]], tasks: List[Dict[str, Any]]
    ) -> str:
        """Infer the crew input key from ``{placeholder}`` tokens, default ``topic``."""
        pattern = re.compile(r"\{(\w+)\}")
        scan = [
            (tasks, ("description", "expected_output")),
            (agents, ("goal", "backstory", "role")),
        ]
        for collection, fields in scan:
            for item in collection:
                for field in fields:
                    match = pattern.search(str(item.get(field) or ""))
                    if match:
                        return match.group(1)
        return "topic"

    def _crew_purpose(self, display_name: str, tasks: List[Dict[str, Any]]) -> str:
        """A short description of what the crew does, for the conversation layer."""
        parts = [display_name]
        for task in tasks:
            text = (
                task.get("description") or task.get("expected_output") or ""
            ).strip()
            if text:
                parts.append(text)
        purpose = " ".join(parts)
        # Keep it safe to embed in a triple-quoted Python string and bounded.
        purpose = purpose.replace('"""', "'''").replace("\\", " ")
        return purpose[:600]

    # Keyword -> preferred A2UI surface kind. Ordered: first match wins.
    _A2UI_KEYWORDS = [
        (
            ("presentation", "slides", "slide deck", "deck", "powerpoint", "pitch"),
            "presentation",
        ),
        (
            (
                "dashboard",
                "kpi",
                "metrics",
                "chart",
                "charts",
                "graph",
                "plot",
                "analytics",
            ),
            "dashboard",
        ),
        (("mindmap", "mind map", "concept map", "tree diagram"), "mindmap"),
        (("quiz", "quizzes", "assessment", "trivia", "exam"), "quiz"),
        (
            ("report", "document", "article", "whitepaper", "summary", "brief"),
            "document",
        ),
    ]

    def _a2ui_hint(self, crew_data: Dict[str, Any], tasks: List[Dict[str, Any]]) -> str:
        """Bias the A2UI composer's surfaceKind from crew/task metadata.

        Sniffs the crew name + task descriptions/expected_output for content-type
        keywords; structured task output (output_pydantic/output_json) implies a
        dashboard. Returns a one-line hint, or "" to let the composer decide.
        """
        haystack = " ".join(
            [str(crew_data.get("name", ""))]
            + [str(t.get("expected_output", "")) for t in tasks]
            + [str(t.get("description", "")) for t in tasks]
        ).lower()
        for words, kind in self._A2UI_KEYWORDS:
            if any(w in haystack for w in words):
                hint = f"Prefer surfaceKind '{kind}'."
                break
        else:
            structured = any(
                t.get("output_pydantic") or t.get("output_json") for t in tasks
            )
            hint = (
                "The output is structured data; prefer a 'dashboard' with Table/Chart/KeyValue."
                if structured
                else ""
            )
        # Safe to embed in a triple-quoted Python string.
        return hint.replace('"""', "'''").replace("\\", " ")

    def _starter_prompts(
        self, crew_data: Dict[str, Any], tasks: List[Dict[str, Any]]
    ) -> str:
        """JSON array of crew-relevant example prompts for the UI empty state.

        Derived from the crew's own task descriptions so the suggestions reflect
        what THIS crew actually does (crews are generated dynamically, so static
        examples would be misleading). Each prompt is the first sentence of a
        task, cleaned to a single line and dropped if it contains template
        placeholders. Returns a JSON array literal (possibly "[]") that is safe
        to inline directly into the React source.
        """
        prompts: List[str] = []
        seen = set()
        for task in tasks:
            text = (
                task.get("description") or task.get("expected_output") or ""
            ).strip()
            if not text:
                continue
            # First sentence, collapsed to a single line.
            text = re.split(r"(?<=[.!?])\s", text.replace("\n", " "))[0].strip()
            text = re.sub(r"\s+", " ", text)
            if not text or "{" in text or "}" in text or len(text) < 12:
                continue
            if len(text) > 100:
                text = text[:100].rsplit(" ", 1)[0].strip() + "…"
            key = text.lower()
            if key in seen:
                continue
            seen.add(key)
            prompts.append(text)
            if len(prompts) >= 3:
                break
        return json.dumps(prompts, ensure_ascii=False)

    def _mcp_block(self, mcp_servers: List[Dict[str, Any]]) -> str:
        """Emit (name, url, transport) tuples for the crew's MCP servers.

        The transport is explicit so the app's MCPServerAdapter connects
        correctly: Databricks-managed MCP is streamable-HTTP (the adapter would
        otherwise default to SSE and time out after ~30s); third-party servers
        keep their configured transport.
        """
        lines = []
        for server in mcp_servers or []:
            name = str(server.get("name", "mcp")).replace('"', "'")
            url = server.get("server_url") or ""
            managed_path = _databricks_mcp_path(url)
            if managed_path:
                # Databricks-managed: keep the host-relative path; always HTTP.
                url = managed_path
                transport = "streamable-http"
            else:
                transport = (
                    "streamable-http"
                    if server.get("server_type") == "streamable"
                    else "sse"
                )
            lines.append(f'    ("{name}", "{url}", "{transport}"),')
        return ("\n".join(lines) + "\n") if lines else ""

    def _spec_for(self, title: str) -> Optional[Dict[str, Any]]:
        """Return the bundle spec for a tool title (resolving class-name aliases)."""
        return _BUNDLEABLE_TOOLS.get(title) or _BUNDLEABLE_TOOLS.get(
            _TOOL_ALIASES.get(title, "")
        )

    def _tool_imports(self, tools: List[str], include_custom: bool) -> str:
        imports: List[str] = []
        for tool in tools:
            spec = self._spec_for(tool)
            if not spec:
                continue
            # Bundled (custom) tools are only importable when bundling is enabled.
            if spec.get("bundle") and not include_custom:
                continue
            stmt = spec["import"]
            if stmt not in imports:
                imports.append(stmt)
        return ("\n".join(imports) + "\n") if imports else ""

    def _clean_config(self, cfg: Dict[str, Any], allowed: List[str]) -> Dict[str, Any]:
        """Keep only allowed, non-secret, non-empty config keys for a factory."""
        clean: Dict[str, Any] = {}
        for key in allowed:
            if key not in cfg:
                continue
            if any(hint in key.lower() for hint in _SECRET_KEY_HINTS):
                continue
            value = cfg[key]
            if value in (None, "", [], {}):
                continue
            clean[key] = value
        return clean

    def _factory_expr(
        self, title: str, spec: Dict[str, Any], cfg: Dict[str, Any]
    ) -> str:
        """Build the tool constructor call, baking in the crew's non-secret config."""
        cls = spec["class"]
        if spec.get("special") == "genie":
            space = cfg.get("space_id") or cfg.get("spaceId") or ""
            if isinstance(space, list):
                space = space[0] if space else ""
            kwargs = [f'space_id=os.environ.get("GENIE_SPACE_ID") or {space!r}']
            rows = cfg.get("max_result_rows")
            if isinstance(rows, int) and rows > 0:
                kwargs.append(f"max_result_rows={rows}")
            return f"{cls}({', '.join(kwargs)})"
        # SerperDevTool: Kasal stores the search kind as `endpoint_type`.
        if title == "SerperDevTool" and cfg.get("endpoint_type") in ("search", "news"):
            cfg = {**cfg, "search_type": cfg["endpoint_type"]}
        clean = self._clean_config(cfg, spec.get("config_keys", []))
        args = [f"**{clean!r}"] if clean else []
        if spec.get("api_key_env"):
            args.insert(0, f'api_key=os.environ.get("{spec["api_key_env"]}")')
        return f"{cls}({', '.join(args)})"

    def _tool_map(
        self,
        tools: List[str],
        tool_configs: Dict[str, Any],
        include_custom: bool,
    ) -> str:
        lines: List[str] = []
        for tool in tools:
            spec = self._spec_for(tool)
            cfg = tool_configs.get(tool, {}) or {}
            if spec and (include_custom or not spec.get("bundle")):
                expr = self._factory_expr(tool, spec, cfg)
                # Key by the title the crew's agents.yaml carries.
                lines.append(f'    "{tool}": lambda: {expr},')
            else:
                # Not reproducible standalone (Kasal-internal tool). Flag it
                # rather than emit a call that NameErrors at runtime.
                self._unsupported_tools.append(tool)
                lines.append(
                    f'    # "{tool}": unsupported standalone — attach via MCP '
                    f"or add an implementation under tools/."
                )
        return ("\n".join(lines) + "\n") if lines else ""

    def _extra_deps(
        self,
        tools: List[str],
        include_custom: bool,
        has_mcp: bool = False,
        runtime: str = "kasal",
    ) -> str:
        seen: set = set()
        lines: List[str] = []
        deps: List[str] = []
        for tool in tools:
            spec = self._spec_for(tool)
            if not spec:
                continue
            if spec.get("bundle") and not include_custom:
                continue
            deps.extend(spec.get("deps", []))
        if has_mcp:
            # The app talks to MCP servers with the SDK directly
            # (agent_server/mcp_tools.py), so `mcp` is the only requirement.
            # `mcpadapt` is gone: it was needed solely because crewai_tools'
            # MCPServerAdapter imported `mcpadapt.core`, and shipping one without
            # the other made every server fail at import with a misleading
            # "missing the 'mcp' package" message.
            deps.append('"mcp>=1.26.0,<1.27.0"')
        if runtime == "crewai":
            # Pinned to a MINOR range, not a floor. This bundle ships no
            # uv.lock, and the pair that broke exports before was a floating
            # crewai + litellm resolving to a mismatch that only failed at the
            # first LLM call — in the customer's workspace. The transport stays
            # Kasal's, so litellm is not pulled in: CrewAI 1.15 moved it to an
            # extra, and not enabling that extra is what keeps it out.
            deps.append(f'"crewai=={_CREWAI_PIN}"')
        for dep in deps:
            if dep not in seen:
                seen.add(dep)
                lines.append(f"    {dep},")
        return ("\n".join(lines) + "\n") if lines else ""

    def _mcp_env_key(self, name: str) -> str:
        """Env var a third-party MCP server reads its bearer from (mirrors agent.py)."""
        slug = "".join(c if c.isalnum() else "_" for c in name.upper()).strip("_")
        return f"{slug}_MCP_TOKEN"

    def _env_keys(
        self, tools: List[str], mcp_servers: Optional[List[Dict[str, Any]]] = None
    ) -> str:
        keys: List[str] = []
        for tool in tools:
            spec = self._spec_for(tool)
            if not spec:
                continue
            for env in spec.get("env", []):
                if env not in keys:
                    keys.append(env)
        # Third-party (non-Databricks-managed) MCP servers need their own token.
        for server in mcp_servers or []:
            if _databricks_mcp_path(server.get("server_url") or ""):
                continue
            key = self._mcp_env_key(str(server.get("name", "mcp")))
            if key not in keys:
                keys.append(key)
        lines = [f"# {key}=" for key in keys]
        return (
            ("\n".join(lines) + "\n") if lines else "# (none required for this crew)\n"
        )

    def _ftype(self, rel_path: str) -> str:
        return _EXT_TYPE.get(Path(rel_path).suffix, "text")

    async def _a2ui_vendor_files(
        self, crew_data: Dict[str, Any]
    ) -> List[Dict[str, str]]:
        """Vendor the ONE shared A2UI composer + bake the workspace's resolved config.

        Ships ``agent_server/a2ui/`` = the portable composer (``__init__.py`` +
        ``compose.py`` + ``stream.py``, copied verbatim from ``src.services.a2ui``)
        plus two baked
        data files: ``catalog.json`` (the catalog the composer may use, resolved
        from this workspace's UIConfig) and ``config.json`` ({enabled, directives}).
        The deployed ``agent.py`` imports this module instead of carrying its own
        copy, so live Kasal chat and the exported app share one implementation.
        Resolution happens in CrewExportService via the shared resolvers; here we
        only fall back to the full bundled catalog for plain exports.
        """
        files: List[Dict[str, str]] = []
        # ``stream.py`` rides along because ``compose.py`` imports it (relatively)
        # for the presentation skeleton, and because the exported app streams its
        # surface the same way live chat does. Both are stdlib-only — the
        # portability tests enforce it.
        for name in (
            "__init__.py",
            "compose.py",
            "json_extract.py",
            "stream.py",
            "incremental_surface.py",
        ):
            src = SHARED_A2UI_DIR / name
            try:
                async with aiofiles.open(src, "r", encoding="utf-8") as f:
                    code = await f.read()
            except Exception as exc:  # noqa: BLE001
                self.logger.warning(f"A2UI shared source missing: {src} ({exc})")
                continue
            files.append(
                {"path": f"agent_server/a2ui/{name}", "content": code, "type": "python"}
            )
        catalog = crew_data.get("a2ui_catalog")
        if not catalog:
            try:
                catalog = json.loads(
                    (SHARED_A2UI_DIR / "catalog.json").read_text(encoding="utf-8")
                )
            except Exception:  # noqa: BLE001
                catalog = {}
        config = {
            "enabled": bool(crew_data.get("a2ui_enabled", True)),
            "directives": crew_data.get("a2ui_directives") or {},
        }
        files.append(
            {
                "path": "agent_server/a2ui/catalog.json",
                "content": json.dumps(catalog, indent=2, ensure_ascii=False),
                "type": "json",
            }
        )
        files.append(
            {
                "path": "agent_server/a2ui/config.json",
                "content": json.dumps(config, indent=2, ensure_ascii=False),
                "type": "json",
            }
        )
        return files

    async def _a2ui_frontend_files(self) -> List[Dict[str, str]]:
        """Vendor the frontend A2UI renderer verbatim into the export.

        Copies the self-contained A2UI module (its own ``lib/`` + ``ui/``, relative
        imports only) to ``frontend/src/a2ui/`` so the deployed app renders surfaces
        with the SAME components Kasal chat uses. The source is the committed copy in
        the template tree (``SHARED_A2UI_FRONTEND_DIR``) — NOT the frontend source —
        so this works even when the export runs inside the DEPLOYED Kasal app, which
        ships the backend but not the frontend source tree. The copy is kept in sync
        with the canonical ``src/frontend/src/services/a2ui`` by a test. Emitted
        VERBATIM (the token-substituting template walk skips this subtree).
        """
        files: List[Dict[str, str]] = []
        base = SHARED_A2UI_FRONTEND_DIR
        if not base.is_dir():
            self.logger.warning(f"Shared frontend A2UI module missing: {base}")
            return files
        for path in sorted(base.rglob("*")):
            if not path.is_file():
                continue
            if ".test." in path.name or path.name in _SKIP_FILES:
                continue
            rel = path.relative_to(base).as_posix()
            try:
                async with aiofiles.open(path, "r", encoding="utf-8") as f:
                    content = await f.read()
            except (UnicodeDecodeError, ValueError):
                self.logger.warning(f"Skipping non-text A2UI frontend file: {rel}")
                continue
            files.append(
                {
                    "path": f"frontend/src/a2ui/{rel}",
                    "content": content,
                    "type": self._ftype(rel),
                }
            )
        return files

    async def _bundle_tool_files(self, tools: List[str]) -> List[Dict[str, str]]:
        """Emit self-contained impls for the bundled tools the crew uses.

        Their ``src.`` imports are re-rooted onto the vendored runtime, exactly
        as the runtime's own files are. Without this, ``perplexity_tool.py``
        shipped with a live ``from src.services.tools.base import BaseTool`` —
        a module that does not exist in a standalone app, so the tool raised
        ImportError on first use in every export that carried it.
        """
        files: List[Dict[str, str]] = []
        emitted: set = set()
        for tool in tools:
            spec = self._spec_for(tool)
            if not spec or not spec.get("bundle"):
                continue
            filename, source = spec["bundle"]
            if filename in emitted:
                continue
            base = BUNDLED_TOOLS_DIR if source == "bundled" else CUSTOM_TOOLS_DIR
            tool_path = base / filename
            if not tool_path.exists():
                self.logger.warning(f"Bundled tool source missing: {tool_path}")
                continue
            try:
                async with aiofiles.open(tool_path, "r", encoding="utf-8") as f:
                    code = await f.read()
            except Exception as exc:  # noqa: BLE001
                self.logger.warning(f"Could not read bundled tool {filename}: {exc}")
                continue
            files.append(
                {
                    "path": f"tools/{filename}",
                    "content": rewrite_import_root(code),
                    "type": "python",
                }
            )
            emitted.add(filename)
        return files
