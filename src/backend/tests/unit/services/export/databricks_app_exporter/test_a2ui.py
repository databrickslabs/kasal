"""DatabricksAppExporter: A2UI in the export, its baked config and themes, and the composer."""

import ast
import asyncio
import json
import re
import sys

import pytest

from .support import exported_files


class TestA2UIBakedConfig:
    """A2UI in the export: the catalog, the baked config and themes, and how surfaces render."""

    @pytest.mark.asyncio
    async def test_a2ui_catalog_shipped(self, exporter, crew_data):

        files = exported_files(await exporter.export(crew_data, {}))
        # The catalog now lives inside the vendored composer package.
        assert "agent_server/a2ui/catalog.json" in files
        # The old standalone catalog file is gone (replaced by the package).
        assert "agent_server/a2ui_catalog.json" not in files
        catalog = json.loads(files["agent_server/a2ui/catalog.json"])
        assert isinstance(catalog.get("components"), dict) and catalog["components"]
        assert "surfaceKinds" in catalog
        # Core components the composer/renderer rely on.
        for comp in (
            "Markdown",
            "Table",
            "Chart",
            "Mindmap",
            "Quiz",
        ):
            assert comp in catalog["components"]
        # Quiz is a first-class surface kind (interactive assessment).
        assert "quiz" in catalog["surfaceKinds"]

    @pytest.mark.asyncio
    async def test_a2ui_composer_vendored_not_inlined(self, exporter, crew_data):
        """The composer is the ONE shared module vendored under agent_server/a2ui/,
        imported by agent.py — not a second inline copy that could drift."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/a2ui/__init__.py" in files
        assert "agent_server/a2ui/compose.py" in files
        compose = files["agent_server/a2ui/compose.py"]
        # The real composer + the shared resolvers live in the vendored module.
        assert "def compose_a2ui(" in compose
        assert "def a2ui_system_prompt(" in compose
        assert "def guidance_for(" in compose
        agent = files["agent_server/agent.py"]
        # agent.py imports the shared composer instead of defining its own prompt.
        assert "from agent_server.a2ui.compose import" in agent
        assert "def _a2ui_system_prompt(" not in agent  # no inline duplicate

    @pytest.mark.asyncio
    async def test_a2ui_package_imports_without_kasal_source(
        self, exporter, crew_data, tmp_path
    ):
        """The exported app has no ``src`` package, so its vendored composer
        must import in an interpreter that cannot see Kasal at all. The package
        used to ship the live ``__init__.py``, which imports the runner from
        ``src``: every exported app then died at ``import agent_server.a2ui``."""
        files = exported_files(await exporter.export(crew_data, {}))
        (tmp_path / "agent_server").mkdir()
        (tmp_path / "agent_server" / "__init__.py").write_text("")
        for path, content in files.items():
            if path.startswith("agent_server/a2ui/"):
                dest = tmp_path / path
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text(content, encoding="utf-8")
        probe = (
            "import sys; sys.path[:0] = [sys.argv[1]]; "
            "from agent_server.a2ui.compose import compose_a2ui, guidance_for, "
            "load_catalog; "
            "from agent_server.a2ui.stream import SurfaceStreamer; "
            "print(load_catalog(sys.argv[1] + '/agent_server/a2ui/catalog.json')"
            ".get('surfaceKinds') is not None)"
        )

        # -I: no PYTHONPATH, no user site, no current directory — no ``src``.
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-c",
            probe,
            str(tmp_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await asyncio.wait_for(proc.communicate(), timeout=60)

        assert proc.returncode == 0, err.decode()
        assert out.decode().strip() == "True"

    @pytest.mark.asyncio
    async def test_a2ui_config_baked(self, exporter, crew_data):
        """The workspace's resolved UIConfig (enabled + per-deliverable directives)
        is baked next to the composer so the deployed app matches live chat."""

        files = exported_files(await exporter.export(crew_data, {}))
        assert "agent_server/a2ui/config.json" in files
        config = json.loads(files["agent_server/a2ui/config.json"])
        assert set(config) == {"enabled", "directives"}
        assert isinstance(config["enabled"], bool)
        assert isinstance(config["directives"], dict)

    @pytest.mark.asyncio
    async def test_a2ui_config_reflects_workspace(self, exporter, crew_data):
        """A minimal catalog choice + directives flow from crew_data into the bake."""

        crew = dict(
            crew_data,
            a2ui_enabled=False,
            a2ui_catalog={"surfaceKinds": ["document"], "components": {"Markdown": {}}},
            a2ui_directives={"presentation": "aim for about 8 slides"},
        )
        files = exported_files(await exporter.export(crew, {}))
        catalog = json.loads(files["agent_server/a2ui/catalog.json"])
        assert set(catalog["components"]) == {"Markdown"}  # restricted as configured
        config = json.loads(files["agent_server/a2ui/config.json"])
        assert config["enabled"] is False
        assert config["directives"]["presentation"] == "aim for about 8 slides"

    @pytest.mark.asyncio
    async def test_a2ui_rich_surface_kinds_cover_live_renderer(
        self, exporter, crew_data
    ):
        """App.tsx's RICH set gates which composed surfaces actually render — a kind
        the shared composer can emit but that's absent here is silently dropped. The
        shared renderer (live chat) supports flashcards + map (added in the a2ui
        flashcards/map work); regression-guard that the export kept up so those
        surfaces aren't dropped on the deployed app."""
        surfaces = exported_files(await exporter.export(crew_data, {}))[
            "frontend/src/components/RichSurface.tsx"
        ]
        # Extract the kinds listed in `const RICH = new Set([...])`.
        m = re.search(r"const RICH = new Set\((\[[^\]]*\])\)", surfaces, re.DOTALL)
        assert m, "could not find the RICH surface-kind set in RichSurface.tsx"
        rich = set(re.findall(r"'([a-z]+)'", m.group(1)))
        expected = {
            "document",
            "dashboard",
            "mindmap",
            "quiz",
            "flashcards",
            "map",
        }
        missing = expected - rich
        assert (
            not missing
        ), f"RichSurface.tsx RICH set is missing surface kinds: {sorted(missing)}"

    @pytest.mark.asyncio
    async def test_a2ui_surfaces_inherit_workspace_palette(self, exporter, crew_data):
        """Exported surfaces must theme via the SAME --a2-* token contract as Kasal
        chat: index.css maps the shadcn utilities to hsl(var(--a2-*)) and App.tsx
        injects themeToTokens(workspace palette) onto each surface. Otherwise the
        deployed app's cards/dashboards render with a static theme that ignores the
        workspace branding (the gap this closes)."""
        files = exported_files(await exporter.export(crew_data, {}))
        css = files["frontend/src/index.css"]
        surfaces = files["frontend/src/components/RichSurface.tsx"]
        themes = files["frontend/src/lib/surfaceThemes.ts"]
        # The Tailwind utilities the primitives use resolve to the --a2-* tokens.
        assert "--a2-card:" in css and "--a2-background:" in css
        assert "--color-card: hsl(var(--a2-card))" in css
        assert "--color-background: hsl(var(--a2-background))" in css
        # App injects the workspace palette as those tokens on every surface.
        assert "themeToTokens(framePalette(" in surfaces
        assert "paletteForKind" in themes
        assert "kasal-a2ui" in surfaces

    @pytest.mark.asyncio
    async def test_a2ui_surfaces_support_fullscreen(self, exporter, crew_data):
        """Every rich surface gets a native full-screen control (matching chat's
        expand), backed by the .kasal-a2ui:fullscreen page styling."""
        files = exported_files(await exporter.export(crew_data, {}))
        app = files["frontend/src/components/RichSurface.tsx"]
        css = files["frontend/src/index.css"]
        assert "Maximize2" in app
        assert "requestFullscreen" in app and "exitFullscreen" in app
        assert ".kasal-a2ui:fullscreen" in css

    @pytest.mark.asyncio
    async def test_a2ui_themes_baked_into_frontend(self, exporter, crew_data):
        """The workspace's deck/quiz palettes are baked into the frontend's
        baked.json (frontend-only, NOT config.json) so the deployed app's themes
        match this workspace's live chat. Unconfigured → {} (built-in themes),
        token always substituted."""

        # Default: no workspace themes → empty object, no leftover token.
        files = exported_files(await exporter.export(crew_data, {}))
        baked = files["frontend/src/baked.json"]
        assert "{{WORKSPACE_THEMES_JSON}}" not in baked
        assert json.loads(baked)["workspaceThemes"] == {}
        assert (
            "WORKSPACE_THEMES = baked.workspaceThemes as Record<string, Palette>"
            in files["frontend/src/baked.ts"]
        )
        surfaces = files["frontend/src/components/RichSurface.tsx"]
        assert "themesFor('presentation')" in surfaces
        assert "themesFor('quiz')" in surfaces
        assert (
            "WORKSPACE_THEMES[deliverable]"
            in files["frontend/src/lib/surfaceThemes.ts"]
        )
        # Configured: the palette flows into the baked literal.
        themes = {"presentation": {"accent": "#2272B4", "background": "#FFFFFF"}}
        crew = dict(crew_data, a2ui_themes=themes)
        baked2 = exported_files(await exporter.export(crew, {}))[
            "frontend/src/baked.json"
        ]
        assert json.loads(baked2)["workspaceThemes"] == themes
        # Themes are frontend-only — never written into the composer config.
        config = json.loads(
            exported_files(await exporter.export(crew, {}))[
                "agent_server/a2ui/config.json"
            ]
        )
        assert "themes" not in config

    @pytest.mark.asyncio
    async def test_deck_theme_pick_namespaced_by_workspace_default(
        self, exporter, crew_data
    ):
        """A stale localStorage deck/quiz theme pick from an earlier build must not
        shadow a freshly-baked workspace palette. A plain
        `localStorage.getItem(KEY) || defaultId` seed auto-persists the built-in
        default (e.g. 'midnight' when no workspace palette existed) and then overrides
        the workspace theme on the next export — the deck opens on Midnight and the
        workspace branding is silently ignored. The seed MUST be namespaced by the
        current workspace default so a config change surfaces the new palette."""
        files = exported_files(await exporter.export(crew_data, {}))
        surfaces = files["frontend/src/components/RichSurface.tsx"]
        hook = files["frontend/src/hooks/useDeckThemeChoice.ts"]
        # The buggy plain-seed pattern must be gone for BOTH deck and quiz.
        for src in (surfaces, hook):
            assert "localStorage.getItem(DECK_THEME_KEY) || defaultId" not in src
            assert "localStorage.getItem(QUIZ_THEME_KEY) || defaultId" not in src
        # Pick is namespaced by the current workspace default (base), so a stale pick
        # from an earlier baked default is discarded — for both deck surfaces.
        assert "useDeckThemeChoice(DECK_THEME_KEY, themes, defaultId)" in surfaces
        assert "useDeckThemeChoice(QUIZ_THEME_KEY, themes, defaultId)" in surfaces
        assert "v.base === defaultId" in hook

    @pytest.mark.asyncio
    async def test_deck_surface_frame_follows_picked_theme(self, exporter, crew_data):
        """A deck surface's outer frame must follow the ACTIVE picked theme, not the
        static workspace palette. Otherwise switching the deck theme recolors only the
        slide inside while the frame stays on the workspace palette (e.g. a black frame
        around a Slate deck). The deck surfaces pass their active theme to SurfaceShell,
        which derives the frame's --a2-* tokens from it."""
        files = exported_files(await exporter.export(crew_data, {}))
        surfaces = files["frontend/src/components/RichSurface.tsx"]
        themes = files["frontend/src/lib/surfaceThemes.ts"]
        assert "function deckToPalette(" in themes
        # SurfaceShell derives frame tokens from the picked deck theme when given one
        # (the frameTheme branch leads the palette resolution).
        assert "framePalette(kind, deliverable, frameTheme)" in surfaces
        assert "frameTheme" in themes and "? deckToPalette(frameTheme)" in themes
        # Both deck surfaces (presentation + quiz) hand their active theme to the frame.
        assert surfaces.count("frameTheme={theme}") >= 2

    @pytest.mark.asyncio
    async def test_a2ui_surface_dedupes_the_text_bubble(self, exporter, crew_data):
        """Parity with Kasal chat: a composed surface IS the canonical answer render,
        so the exported App must show the surface XOR the raw text bubble — never both
        (otherwise a Genie table/dashboard prints twice)."""
        app = exported_files(await exporter.export(crew_data, {}))[
            "frontend/src/components/Thread.tsx"
        ]
        # The render branch chooses one or the other (ternary), not Prose + surface.
        assert "RICH.has(m.a2ui.surfaceKind) ? (" in app
        assert "<RichSurface surface={m.a2ui} />" in app
        assert "<Prose text={m.text} />" in app

    @pytest.mark.asyncio
    async def test_a2ui_prose_only_surface_gate(self, exporter, crew_data):
        """agent.py must drop a prose-only dashboard/document surface (no real
        deliverable component) so a plain answer keeps its text instead of being
        wrapped in a Text-only surface that double-renders."""
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "_a2ui_has_data_component" in agent
        # The deliverable-bearing components that keep a surface (incl. the new ones).
        for comp in ("Forecast", "Graph", "Sequence", "Album", "Chart", "Table"):
            assert comp in agent, comp

    @pytest.mark.asyncio
    async def test_a2ui_palette_resolves_from_root_component(self, exporter, crew_data):
        """A surface rooted on a component-based deliverable (Forecast/Graph/Sequence/
        Album) must brand from that component, mirroring Kasal chat's A2uiSurface."""
        files = exported_files(await exporter.export(crew_data, {}))
        app = files["frontend/src/lib/surfaceThemes.ts"]
        assert "ROOT_COMPONENT_TO_DELIVERABLE" in app
        assert "function deliverableForSurface(" in app
        assert (
            "deliverableForSurface(surface)"
            in files["frontend/src/components/RichSurface.tsx"]
        )
        for deliverable in ("forecast", "graph", "sequence", "album"):
            assert deliverable in app, deliverable


class TestA2UIComposer:
    """The exported A2UI composer: present, off the critical path, enabled, and its keyword hints."""

    @pytest.mark.asyncio
    async def test_a2ui_composer_present(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "def _compose_a2ui(" in agent
        assert "A2UI_ENABLED" in agent

    @pytest.mark.asyncio
    async def test_a2ui_composed_off_critical_path(self, exporter, crew_data):
        """The surface is composed out-of-band (so the answer request returns fast
        and can't be dropped by the Databricks Apps proxy timeout): both endpoints
        schedule a background compose and NO LONGER return it inline in
        custom_outputs. The UI polls GET /a2ui/{id} instead."""
        files = exported_files(await exporter.export(crew_data, {}))
        agent = files["agent_server/agent.py"]
        # Background scheduling on both turns; no inline custom_outputs surface.
        assert "def _schedule_a2ui(" in agent
        assert agent.count("_schedule_a2ui(message, output_text, session_id)") == 2
        assert 'custom_outputs={"a2ui"' not in agent
        # The poll store is shipped and the route is exposed.
        assert "agent_server/a2ui_store.py" in files
        assert (
            '@app.get("/a2ui/{conversation_id}")'
            in files["agent_server/start_server.py"]
        )
        # The frontend polls for the surface and patches the message when ready.
        assert "export async function fetchA2ui(" in files["frontend/src/api.ts"]
        assert "pollA2ui(" in files["frontend/src/hooks/useChat.ts"]

    @pytest.mark.asyncio
    async def test_a2ui_enabled_in_app_yaml(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        assert "A2UI_ENABLED" in files["app.yaml"]
        assert "A2UI_ENABLED" in files[".env.example"]

    @pytest.mark.asyncio
    async def test_a2ui_hint_presentation_keyword(self, exporter):
        crew = {
            "id": "p1",
            "name": "Pitch Builder",
            "agents": [
                {
                    "id": "a1",
                    "name": "Maker",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "llm": "databricks-claude-sonnet-4-5",
                    "tools": [],
                }
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "Build",
                    "description": "Build a slide deck.",
                    "expected_output": "A 5-slide presentation.",
                    "agent_id": "a1",
                    "tools": [],
                }
            ],
        }
        agent = exported_files(await exporter.export(crew, {}))["agent_server/agent.py"]
        assert 'A2UI_HINT = """Prefer surfaceKind \'presentation\'."""' in agent

    @pytest.mark.asyncio
    async def test_a2ui_hint_empty_when_no_keywords(self, exporter):
        crew = {
            "id": "h1",
            "name": "Helper",
            "agents": [
                {
                    "id": "a1",
                    "name": "A",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "llm": "databricks-claude-sonnet-4-5",
                    "tools": [],
                }
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "Answer",
                    "description": "Answer the user.",
                    "expected_output": "A helpful answer.",
                    "agent_id": "a1",
                    "tools": [],
                }
            ],
        }
        agent = exported_files(await exporter.export(crew, {}))["agent_server/agent.py"]
        assert 'A2UI_HINT = """"""' in agent
        ast.parse(agent, filename="agent_server/agent.py")

    @pytest.mark.asyncio
    async def test_a2ui_hint_quiz_keyword(self, exporter):
        """A quiz/assessment crew biases the composer toward the 'quiz' surface."""
        crew = {
            "id": "q1",
            "name": "Quiz Maker",
            "agents": [
                {
                    "id": "a1",
                    "name": "Maker",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "llm": "databricks-claude-sonnet-4-5",
                    "tools": [],
                }
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "Build",
                    "description": "Create a multiple-choice quiz.",
                    "expected_output": "A 10-question assessment.",
                    "agent_id": "a1",
                    "tools": [],
                }
            ],
        }
        agent = exported_files(await exporter.export(crew, {}))["agent_server/agent.py"]
        assert 'A2UI_HINT = """Prefer surfaceKind \'quiz\'."""' in agent

    @pytest.mark.asyncio
    async def test_a2ui_quiz_surface_wired_in_composer(self, exporter, crew_data):
        """The composer prompt teaches the 'quiz' surface and the rich-intent
        heuristic treats quiz keywords as a rich (A2UI) request. The prompt now
        lives in the vendored shared composer, not inline in agent.py."""
        files = exported_files(await exporter.export(crew_data, {}))
        compose = files["agent_server/a2ui/compose.py"]
        # System prompt instructs the model to build ONE Quiz component for quizzes.
        assert "surfaceKind from the USER'S REQUEST" in compose
        assert "for an explicitly requested quiz use 'quiz'" in compose
        # Rich-intent vocabulary (vendored beside the composer, which imports it)
        # includes quiz terms so the surface is composed.
        assert '"quiz",' in files["agent_server/a2ui/request_intent.py"]
        assert "Do not infer a quiz from the word assessment" in compose
