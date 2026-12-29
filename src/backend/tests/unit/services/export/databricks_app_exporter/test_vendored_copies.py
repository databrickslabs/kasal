"""DatabricksAppExporter: the vendored A2UI renderer and Responses handler stay in sync with their sources."""

import ast

import pytest

from src.services.export.databricks_app_exporter import (
    SHARED_A2UI_FRONTEND_DIR,
    TEMPLATE_DIR,
)

from .support import (
    CANONICAL_CODEX_HANDLER,
    CODEX_HANDLER_SIBLINGS,
    CODEX_IMPORT_ALIASES,
    FRONTEND_A2UI_SOURCE_DIR,
    exported_files,
    rel_text_files,
)


class TestA2uiFrontendVendor:
    @pytest.mark.asyncio
    async def test_renderer_and_lib_shipped(self, exporter, crew_data):
        """The exported app must ship the A2UI renderer + the lib files its
        App.tsx imports; otherwise its standalone `vite build` fails with
        'Could not resolve ./a2ui/A2UIRenderer'."""
        files = exported_files(await exporter.export(crew_data, {}))
        for required in [
            "frontend/src/a2ui/A2UIRenderer.tsx",
            "frontend/src/a2ui/types.ts",
            "frontend/src/a2ui/lib/download.ts",
            "frontend/src/a2ui/lib/markdown.tsx",
            "frontend/src/a2ui/lib/deckThemes.ts",
        ]:
            assert required in files, f"missing {required}"

    @pytest.mark.asyncio
    async def test_a2ui_frontend_emitted_verbatim(self, exporter, crew_data):
        """The vendored A2UI is emitted verbatim (the token-substituting template
        walk skips it) and only ONCE (no duplicate path)."""
        result = await exporter.export(crew_data, {})
        paths = [f["path"] for f in result["files"]]
        a2ui_paths = [p for p in paths if p.startswith("frontend/src/a2ui/")]
        assert a2ui_paths, "no a2ui frontend files emitted"
        assert len(a2ui_paths) == len(set(a2ui_paths)), "duplicate a2ui paths emitted"

    def test_vendor_in_sync_with_frontend_source(self):
        """The committed template copy must match the canonical frontend A2UI
        source. On failure, re-vendor: copy src/frontend/src/shared/a2ui into
        SHARED_A2UI_FRONTEND_DIR (excluding *.test.* and CLAUDE.md).

        This guard MUST NOT skip when the canonical tree is missing: a drift
        guard that vanishes when a directory moves reads as green while
        protecting nothing (which is exactly what happened here — it pointed at
        ``<repo>/frontend/...`` and skipped silently for months)."""
        canonical = FRONTEND_A2UI_SOURCE_DIR
        assert canonical.is_dir(), (
            f"canonical frontend A2UI source not found at {canonical} — the "
            "directory moved; fix FRONTEND_A2UI_SOURCE_DIR rather than skipping"
        )
        want = rel_text_files(canonical)
        got = rel_text_files(SHARED_A2UI_FRONTEND_DIR)
        assert set(got) == set(want), (
            f"a2ui vendor file-set drift — only in template: {set(got) - set(want)}; "
            f"only in source: {set(want) - set(got)}"
        )
        mismatched = [rel for rel in want if want[rel] != got.get(rel)]
        assert not mismatched, f"a2ui vendor content drift in: {mismatched}"


class TestResponsesHandlerVendor:
    @pytest.mark.asyncio
    async def test_codex_handler_shipped_and_wired(self, exporter, crew_data):
        """The export must ship and wire the vendored Responses handler."""
        files = exported_files(await exporter.export(crew_data, {}))
        assert (
            "agent_server/databricks_responses_llm.py" in files
        ), "handler not shipped"
        factory = files["agent_server/llm_factory.py"]
        assert (
            "DatabricksResponsesLLM" in factory
        ), "codex branch not wired to the handler"
        # The bare OpenAICompletion path must no longer be used for codex.
        assert (
            "from agent_server.databricks_responses_llm import DatabricksResponsesLLM"
            in factory
        )

    def test_codex_handler_in_sync_with_source(self):
        """The vendored handler must match Kasal's canonical
        src/services/llm/handlers/databricks_responses_llm.py. On failure, re-copy it.

        Compared as ASTs, not bytes: the canonical file is black-formatted and
        the template tree is excluded from black (pyproject.toml), so a byte
        comparison fails on pure reformatting. A guard that cries wolf gets
        weakened; an AST guard only fires on semantic drift.

        Missing canonical is a hard failure, not a skip — see
        test_vendor_in_sync_with_frontend_source for why."""
        vendored = TEMPLATE_DIR / "agent_server" / "databricks_responses_llm.py"
        assert vendored.is_file(), "vendored codex handler missing from the template"
        assert CANONICAL_CODEX_HANDLER.is_file(), (
            f"canonical codex handler not found at {CANONICAL_CODEX_HANDLER} — the "
            "file moved; fix CANONICAL_CODEX_HANDLER rather than skipping"
        )

        # The two copies import the same symbols from different paths: the
        # backend from its own package, the export from the vendored runtime it
        # ships. Normalize those import lines so real drift is still caught.
        def _normalize(text: str) -> str:
            text = text.replace("agent_server.kasal_runtime.core.", "src.core.")
            for stale, canonical_import in CODEX_IMPORT_ALIASES:
                text = text.replace(stale, canonical_import)
            return text

        want = ast.dump(
            ast.parse(_normalize(CANONICAL_CODEX_HANDLER.read_text("utf-8")))
        )
        got = ast.dump(ast.parse(_normalize(vendored.read_text("utf-8"))))
        assert got == want, (
            "codex handler drift — re-copy "
            f"{CANONICAL_CODEX_HANDLER} into the template's agent_server/"
        )

    @pytest.mark.parametrize("name", CODEX_HANDLER_SIBLINGS)
    def test_codex_handler_siblings_in_sync_with_source(self, name):
        """Each module the handler imports from its own directory is vendored
        next to it and matches Kasal's canonical copy, compared as ASTs (see
        test_codex_handler_in_sync_with_source). A missing canonical is a hard
        failure, not a skip."""
        canonical = CANONICAL_CODEX_HANDLER.parent / name
        vendored = TEMPLATE_DIR / "agent_server" / name
        assert vendored.is_file(), f"vendored {name} missing from the template"
        assert canonical.is_file(), (
            f"canonical {name} not found at {canonical} — the file moved; fix "
            "CODEX_HANDLER_SIBLINGS rather than skipping"
        )
        want = ast.dump(ast.parse(canonical.read_text("utf-8")))
        got = ast.dump(ast.parse(vendored.read_text("utf-8")))
        assert (
            got == want
        ), f"{name} drift — re-copy {canonical} into the template's agent_server/"
