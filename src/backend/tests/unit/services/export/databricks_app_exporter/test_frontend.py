"""DatabricksAppExporter: the exported frontend, its chat UI and citations."""

import json
import re

import pytest

from src.services.export.databricks_app_exporter import SHARED_A2UI_FRONTEND_DIR

from .support import exported_files


class TestExportedFrontend:
    """The exported frontend: bundled, its declared deps, the shared renderer, starter prompts and the static server."""

    @pytest.mark.asyncio
    async def test_a2ui_frontend_imports_are_declared_deps(self, exporter, crew_data):
        """Every npm package the vendored frontend/src/a2ui/ tree imports must be
        declared in the exported package.json (deps or devDeps). The exporter copies
        the shared a2ui tree verbatim — when a component pulls in a new package
        (e.g. LeafletMap.tsx importing 'leaflet'/'react-leaflet'), forgetting to add
        it here makes the deployed app's `vite build` fail to resolve the import.
        Test-only packages are excluded since .test. files are not shipped."""

        files = exported_files(await exporter.export(crew_data, {}))
        pkg = json.loads(files["frontend/package.json"])
        declared = set(pkg.get("dependencies", {})) | set(
            pkg.get("devDependencies", {})
        )
        # react-leaflet bundles its own types and re-exports leaflet; @types/* is a
        # dev concern only. Test runners/utilities never reach the build.
        test_only = {"@testing-library/react", "vitest", "@vitejs/plugin-react"}

        # Bare module specifiers (not relative/absolute) from the vendored tree.
        import_re = re.compile(r"""(?:from|import)\s+['"]([^'".][^'"]*)['"]""")
        # Comments must be stripped first: the pattern keys off the bare word
        # "from", so ordinary prose like `// distinct from 'two-column', which…`
        # would otherwise be read as an import of a package named "two-column".
        comment_re = re.compile(r"/\*.*?\*/|//[^\n]*", re.S)
        imported: set[str] = set()
        for path, content in files.items():
            if not path.startswith("frontend/src/a2ui/"):
                continue
            if not path.endswith((".ts", ".tsx")):
                continue
            for spec in import_re.findall(comment_re.sub(" ", content)):
                # Normalize "leaflet/dist/leaflet.css" / "@scope/pkg/sub" → package root.
                if spec.startswith("@"):
                    root = "/".join(spec.split("/")[:2])
                else:
                    root = spec.split("/")[0]
                imported.add(root)

        missing = {p for p in imported if p not in declared and p not in test_only}
        assert (
            "leaflet" in imported and "react-leaflet" in imported
        ), "expected the vendored a2ui tree to include LeafletMap's imports"
        assert (
            not missing
        ), f"a2ui frontend imports not declared in exported package.json: {sorted(missing)}"

    @pytest.mark.asyncio
    async def test_frontend_bundled_not_cloned(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        assert "frontend/package.json" in files
        assert "frontend/src/a2ui/A2UIRenderer.tsx" in files
        assert "frontend/src/App.tsx" in files
        start_app = files["scripts/start_app.py"]
        assert "databricks/app-templates" not in start_app
        assert "clone_frontend_if_needed" not in start_app
        assert 'Path("frontend")' in start_app

    @pytest.mark.asyncio
    async def test_frontend_renderer_vendored_from_shared(self, exporter, crew_data):
        """The export ships the ONE shared frontend renderer (self-contained, with
        its own lib/ + ui/), byte-identical to live Kasal — not a drifted copy."""

        files = exported_files(await exporter.export(crew_data, {}))
        for rel in (
            # components.tsx was split into a components/ package; the barrel is
            # the public surface and the split modules must all ship.
            "frontend/src/a2ui/components/index.ts",
            "frontend/src/a2ui/components/primitives.tsx",
            "frontend/src/a2ui/components/data.tsx",
            "frontend/src/a2ui/components/diagrams.tsx",
            "frontend/src/a2ui/A2UIRenderer.tsx",
            "frontend/src/a2ui/componentRegistry.ts",
            "frontend/src/a2ui/resolve.ts",
            "frontend/src/a2ui/lib/deckThemes.ts",
            "frontend/src/a2ui/lib/download.ts",
            "frontend/src/a2ui/lib/markdown.tsx",
            "frontend/src/a2ui/lib/surfaceContext.ts",
            "frontend/src/a2ui/ui/button.tsx",
        ):
            assert rel in files, f"missing vendored {rel}"
        # The drifted top-level lib copies are gone (only the shell's cn remains).
        assert "frontend/src/lib/download.ts" not in files
        assert "frontend/src/lib/deckThemes.ts" not in files
        assert "frontend/src/lib/markdown.tsx" not in files
        # Byte-identical to the live source → genuinely one implementation.
        # Checks every module in the components/ package, not just one file, so a
        # split module that drifts (or is never re-vendored) is caught.
        for src in sorted((SHARED_A2UI_FRONTEND_DIR / "components").glob("*.ts*")):
            rel = f"frontend/src/a2ui/components/{src.name}"
            assert rel in files, f"missing vendored {rel}"
            assert files[rel] == src.read_text(encoding="utf-8"), f"drift in {rel}"
        # Renderer unit-test files are not shipped (the export only builds).
        assert not any(
            p.startswith("frontend/src/a2ui/") and ".test." in p for p in files
        )

    @pytest.mark.asyncio
    async def test_frontend_has_no_node_modules_or_dist(self, exporter, crew_data):
        """Build artifacts/deps must never be shipped in the export."""
        files = exported_files(await exporter.export(crew_data, {}))
        for p in files:
            assert "node_modules" not in p.split("/")
            assert "dist" not in p.split("/")

    @pytest.mark.asyncio
    async def test_starter_prompts_token_is_valid_json(self, exporter, crew_data):
        """The starter-prompts token must render to a valid JS/JSON array literal."""

        files = exported_files(await exporter.export(crew_data, {}))
        baked = files["frontend/src/baked.json"]
        assert "{{STARTER_PROMPTS_JSON}}" not in baked  # token substituted
        prompts = json.loads(baked)["starterPrompts"]
        assert isinstance(prompts, list)
        assert (
            "STARTER_PROMPTS: string[] = baked.starterPrompts"
            in files["frontend/src/baked.ts"]
        ), "STARTER_PROMPTS declaration missing"
        # crew_data's tasks contain {placeholders}, so they are filtered out.
        assert prompts == []

    @pytest.mark.asyncio
    async def test_starter_prompts_derived_from_tasks(self, exporter):

        crew = {
            "id": "s1",
            "name": "Sales Analyst",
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
                    "name": "Analyze",
                    "description": "Analyze quarterly sales performance by region. Then rank them.",
                    "expected_output": "A ranked summary.",
                    "agent_id": "a1",
                    "tools": [],
                }
            ],
        }
        baked = exported_files(await exporter.export(crew, {}))[
            "frontend/src/baked.json"
        ]
        prompts = json.loads(baked)["starterPrompts"]
        # First sentence of the task description becomes a starter prompt.
        assert prompts == ["Analyze quarterly sales performance by region."]

    @pytest.mark.asyncio
    async def test_display_name_with_a_quote_stays_a_valid_literal(
        self, exporter, crew_data
    ):
        """The sidebar title used to be baked as `{'{{DISPLAY_NAME}}'}` in App.tsx,
        so a crew named "Bob's crew" closed the string early and the deployed
        app's `vite build` failed. It is now a JSON string literal in baked.json."""
        crew = dict(crew_data, name="Bob's crew")
        files = exported_files(await exporter.export(crew, {}))
        assert json.loads(files["frontend/src/baked.json"])["displayName"] == (
            "Bob'S Crew"
        )
        assert (
            "DISPLAY_NAME: string = baked.displayName" in files["frontend/src/baked.ts"]
        )
        assert "{DISPLAY_NAME}" in files["frontend/src/components/Sidebar.tsx"]

    @pytest.mark.asyncio
    async def test_server_serves_static_without_chat_proxy(self, exporter, crew_data):
        """The agent server serves the built SPA itself (no MLflow chat proxy,
        which double-encodes gzip and breaks asset loading)."""
        files = exported_files(await exporter.export(crew_data, {}))
        server = files["agent_server/start_server.py"]
        assert "enable_chat_proxy=True" not in server
        assert "StaticFiles" in server
        assert 'frontend" / "dist"' in server

    @pytest.mark.asyncio
    async def test_start_app_is_single_process(self, exporter, crew_data):
        """start_app builds the SPA but runs only the backend (which serves it);
        there is no separate frontend server."""
        start_app = exported_files(await exporter.export(crew_data, {}))[
            "scripts/start_app.py"
        ]
        assert "npm run build" in start_app
        assert '"npm", "run", "start"' not in start_app
        assert "vite preview" not in start_app

    @pytest.mark.asyncio
    async def test_frontend_uses_tailwind_and_shadcn(self, exporter, crew_data):
        """UI is built on Tailwind v4 + shadcn/ui components, TypeScript-only —
        no hand-written stylesheet."""
        files = exported_files(await exporter.export(crew_data, {}))
        # The old ad-hoc stylesheet is gone; Tailwind entry + tokens replace it.
        assert "frontend/src/styles.css" not in files
        assert "frontend/src/index.css" in files
        assert '@import "tailwindcss"' in files["frontend/src/index.css"]
        # shadcn primitives + the cn() helper are bundled.
        assert "frontend/src/lib/utils.ts" in files
        for comp in ("button", "card", "avatar", "separator"):
            assert f"frontend/src/components/ui/{comp}.tsx" in files
        pkg = files["frontend/package.json"]
        assert "tailwindcss" in pkg and "@tailwindcss/vite" in pkg
        # No JavaScript anywhere in the frontend source (TypeScript-only).
        assert not any(
            p.startswith("frontend/src/") and p.endswith((".js", ".jsx")) for p in files
        )


class TestDatabricksAppKasalUI:
    """The chat UI mirrors Kasal's chat-mode look: sparkle composer with an
    up-arrow send, a 'Recent' session list with a per-session spinner + kebab."""

    @pytest.mark.asyncio
    async def test_composer_matches_kasal(self, exporter, crew_data):
        app = exported_files(await exporter.export(crew_data, {}))[
            "frontend/src/components/Composer.tsx"
        ]
        # Sparkle icon + up-arrow send (Kasal's input), placeholder wording.
        assert "Sparkles" in app and "ArrowUp" in app
        assert "Ask a question" in app
        # The answer-mode pill replaces Kasal's model selector.
        assert "Answer mode" in app

    @pytest.mark.asyncio
    async def test_session_list_matches_kasal(self, exporter, crew_data):
        app = exported_files(await exporter.export(crew_data, {}))[
            "frontend/src/components/Sidebar.tsx"
        ]
        assert "MoreVertical" in app  # vertical kebab like Kasal
        assert "Recent" in app  # section label
        # Per-session running spinner ("icon") keyed on the in-flight set.
        assert "pending.has(s.id)" in app and "animate-spin" in app


class TestDatabricksAppCitations:
    """Source citations: agents emit inline [n](url) markers + a Sources list,
    and the UI renders them as clickable references (open in a new tab)."""

    @pytest.mark.asyncio
    async def test_citation_directive_applied_to_agents(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        agent = files["agent_server/agent.py"]
        settings = files["agent_server/answer_settings.py"]
        assert 'CITATIONS_ENABLED = _env_flag("CITATIONS", "true")' in settings
        assert "CITATION_DIRECTIVE = (" in settings
        assert "def with_citations(backstory: str)" in settings
        # Applied to BOTH the crew agents and the single chat agent.
        assert 'backstory=with_citations(cfg["backstory"])' in agent
        assert agent.count("with_citations(") >= 2

    @pytest.mark.asyncio
    async def test_citations_documented_in_env(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        assert "CITATIONS" in files["app.yaml"]
        assert "CITATIONS=true" in files[".env.example"]

    @pytest.mark.asyncio
    async def test_citation_renderer_shipped(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        # markdown.tsx lives inside the vendored shared renderer module now.
        assert "frontend/src/a2ui/lib/markdown.tsx" in files
        md = files["frontend/src/a2ui/lib/markdown.tsx"]
        # New-tab links + numeric-text citation chips + the linkifier.
        assert "export const mdComponents" in md
        assert 'rel="noopener noreferrer"' in md
        assert "align-super" in md
        assert "export function linkifyCitations" in md
        # Both markdown surfaces use the shared renderer + linkifier.
        for path in (
            "frontend/src/components/Thread.tsx",
            "frontend/src/a2ui/components/primitives.tsx",
        ):
            src = files[path]
            assert "linkifyCitations" in src and "components={mdComponents}" in src
