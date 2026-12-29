"""Paths, patterns and builders shared by the DatabricksAppExporter suites."""

import re

from src.services.export.databricks_app_exporter import TEMPLATE_DIR

# Our placeholder tokens are uppercase {{TOKEN}}; GitHub Actions ${{ vars.X }}
# expressions in deploy.yml are intentionally left untouched.
TOKEN_RE = re.compile(r"\{\{[A-Z_]+\}\}")


# Canonical sources for the vendored copies that ship inside the template tree.
# TEMPLATE_DIR is <repo>/src/backend/src/services/export/templates/databricks_app,
# so parents[3] is <repo>/src/backend/src and parents[5] is <repo>/src.
# These are module-level so the drift guards below fail loudly (not skip) when a
# canonical directory moves — see test_vendor_in_sync_with_frontend_source.
CANONICAL_CODEX_HANDLER = (
    TEMPLATE_DIR.parents[3]
    / "services"
    / "llm"
    / "handlers"
    / "databricks_responses_llm.py"
)

# Modules the codex handler imports from its own directory (relative imports,
# so each copy resolves its sibling). The template ships a copy of each next to
# its copy of the handler.
CODEX_HANDLER_SIBLINGS = (
    "databricks_responses_diagnostics.py",
    "databricks_responses_input.py",
)


FRONTEND_A2UI_SOURCE_DIR = (
    TEMPLATE_DIR.parents[5] / "frontend" / "src" / "shared" / "a2ui"
)


# The vendored codex handler imports the same two symbols as the canonical one,
# but from wherever the exported app can reach them. Rewrite the export's import
# lines to the canonical spelling before comparing, so path differences are not
# reported as drift while real changes still are.
CODEX_IMPORT_ALIASES = [
    (
        "from crewai.events.types.llm_events import LLMCallType",
        "from src.core.events import LLMCallType",
    ),
    (
        "from crewai.llms.providers.openai.completion import OpenAICompletion",
        "from src.core.llm.transport import OpenAICompletion",
    ),
    (
        "from agent_server.kasal_runtime.core.events import LLMCallType",
        "from src.core.events import LLMCallType",
    ),
    (
        "from agent_server.kasal_runtime.core.llm.transport import OpenAICompletion",
        "from src.core.llm.transport import OpenAICompletion",
    ),
]


def exported_files(result):
    """An export result's files, path -> content."""
    return {f["path"]: f["content"] for f in result["files"]}


def assert_temperature_rules(rejects, agent: str) -> None:
    """The measured matrix, asserted on the exported helper.

    Left column was probed against the live Databricks workspace across all
    twelve Claude endpoints — this is the DATABRICKS-served Anthropic path
    (``global.anthropic.*`` / ``us.anthropic.*``), not direct Anthropic.
    """
    for model in (
        "databricks-claude-opus-4-8",
        "us.anthropic.claude-opus-4-8",
        "databricks-claude-opus-4-7",
        "databricks-claude-fable-5",
        # The one that broke a 12-task flow: every call 400'd and fell back.
        "databricks-claude-sonnet-5",
        "global.anthropic.claude-sonnet-5",
        "databricks-claude-opus-5",
        "databricks-gpt-5",
    ):
        assert rejects(model) is True, model
    for model in (
        "databricks-llama-4-maverick",
        # 4-5 is a MINOR version: temperature IS accepted here.
        "databricks-claude-sonnet-4-5",
        "databricks-claude-sonnet-4-6",
        "",
        None,
    ):
        assert rejects(model) is False, model
    assert "OpenAICompletion" in agent


def genie_crew(tool_configs=None):
    """A one-agent crew whose agent uses GenieTool."""
    crew = {
        "id": "x",
        "name": "Genie Bot",
        "agents": [
            {
                "id": "a1",
                "name": "Analyst",
                "role": "Analyst",
                "goal": "Answer {question}",
                "backstory": "bg",
                "llm": "databricks-llama-4-maverick",
                "tools": ["GenieTool"],
            }
        ],
        "tasks": [
            {
                "id": "t1",
                "name": "Answer",
                "description": "Answer {question}",
                "expected_output": "answer",
                "agent_id": "a1",
            }
        ],
        "mcp_servers": [],
    }
    if tool_configs is not None:
        crew["tool_configs"] = tool_configs
    return crew


def rel_text_files(base):
    """Relative-path → content for every text file under ``base``, excluding
    unit tests and OS junk (mirrors the exporter's vendoring filter)."""
    out = {}
    for p in base.rglob("*"):
        if not p.is_file():
            continue
        # CLAUDE.md is dev documentation, not vendored renderer code — it lives in
        # the canonical shared/a2ui dir but is never shipped into the export.
        if ".test." in p.name or p.name in {".DS_Store", "Thumbs.db", "CLAUDE.md"}:
            continue
        if "__pycache__" in p.parts:
            continue
        out[p.relative_to(base).as_posix()] = p.read_text(encoding="utf-8")
    return out
