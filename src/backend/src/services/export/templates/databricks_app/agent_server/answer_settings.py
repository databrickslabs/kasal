"""How this app answers: the depth a request asks for, and whether it cites sources.

Everything here is env-tunable and read once at startup, except the MCP tool
filter, which reads ``MCP_DISABLED_TOOLS`` on every turn.

Answer modes — three runtime depths the UI can pick per request
(``custom_inputs.mode``):
  chat     -> a single LiteAgent (agent.kickoff), fast tools, no crew. Quick Q&A.
  research -> the full crew, fast tools, capped iterations, reasoning off.
  deep     -> the full crew, deep tools, configured iterations + reasoning.
DEFAULT_MODE applies when the client sends none. FAST_MODE_DISABLED_TOOLS lists
MCP tools to drop in chat/research (e.g. slow deep-research ones); FAST_MAX_ITER
caps per-agent loops in research mode.
"""

import os
from contextvars import ContextVar
from typing import Set

from mlflow.types.responses import ResponsesAgentRequest


def _env_flag(name: str, default: str) -> bool:
    """An on/off env var: anything but ``0``/``false``/``no`` is on."""
    return os.environ.get(name, default).strip().lower() not in ("0", "false", "no")


def _env_names(name: str) -> Set[str]:
    """A comma-separated env var as a set of names (blanks dropped)."""
    return {t.strip() for t in os.environ.get(name, "").split(",") if t.strip()}


# --- Answer modes -------------------------------------------------------------
VALID_MODES = ("chat", "research", "deep")
DEFAULT_MODE = os.environ.get("CREW_MODE", "research")
FAST_MAX_ITER = int(os.environ.get("FAST_MAX_ITER", "5"))
FAST_MODE_DISABLED_TOOLS = _env_names("FAST_MODE_DISABLED_TOOLS")
# Agent *reasoning* makes the model emit a structured ``StepObservation``
# (whose ``suggested_refinements`` must be objects). Weaker / local OpenAI-compatible
# models often return those as plain strings, so the reasoning step fails Pydantic
# validation and the runtime falls back to a "conservative replan" — noisy, slower, and
# degraded. Default reasoning ON, but OFF when a local model is configured
# (LOCAL_LLM_BASE_URL set); override explicitly with AGENT_REASONING=true/false.
_REASONING_DEFAULT = "false" if os.environ.get("LOCAL_LLM_BASE_URL") else "true"
REASONING_ENABLED = _env_flag("AGENT_REASONING", _REASONING_DEFAULT)
# The mode of the turn being run. Set on the request thread by the caller; a
# ContextVar so it propagates into the worker thread where the crew is built.
CURRENT_MODE: ContextVar[str] = ContextVar("crew_mode", default="")


def current_mode() -> str:
    return CURRENT_MODE.get() or DEFAULT_MODE


def extract_mode(request: ResponsesAgentRequest) -> str:
    """The depth the request asks for (``custom_inputs.mode``), else DEFAULT_MODE."""
    ci = getattr(request, "custom_inputs", None)
    if isinstance(ci, dict) and ci.get("mode") in VALID_MODES:
        return str(ci["mode"])
    return DEFAULT_MODE


def disabled_mcp_tools(mode: str) -> Set[str]:
    """MCP tool names to drop for a turn in ``mode``.

    MCP_DISABLED_TOOLS is always off; in chat/research mode the deep tools
    (FAST_MODE_DISABLED_TOOLS, e.g. perplexity_research) are also dropped so only
    the fast search/ask tools remain. Deep mode keeps them all.
    """
    disabled = _env_names("MCP_DISABLED_TOOLS")
    if mode != "deep":
        disabled |= FAST_MODE_DISABLED_TOOLS
    return disabled


# --- Source citations ---------------------------------------------------------
# When on (default), agents are told to cite tool-sourced claims with inline
# numbered markdown links (e.g. ``... in October 2022.[1]`` written as
# ``[1](https://source)``) and a closing ``## Sources`` list. The chat UI renders
# a numeric-text link as a small clickable superscript reference. Set CITATIONS=0
# to disable. No-op for crews whose tools return no URLs.
CITATIONS_ENABLED = _env_flag("CITATIONS", "true")
CITATION_DIRECTIVE = (
    "\n\nCITING SOURCES: When a statement is based on information returned by a "
    "search or web tool, cite it. Put an inline numbered marker right after the "
    "sentence it supports, written as a markdown link whose text is just the "
    "number and whose target is the source URL — for example "
    "`... began in October 2022.[1]` where `[1]` is `[1](https://the-source-url)`. "
    "Reuse the same number for the same source. End your answer with a `## Sources` "
    "section listing each source as `1. [Title](https://the-source-url)`. "
    "Only ever cite real URLs returned by your tools — never invent or guess links. "
    "If no tool URLs are available, omit citations and the Sources section."
)


def with_citations(backstory: str) -> str:
    """Append the citation directive to a backstory when citations are enabled."""
    if not CITATIONS_ENABLED:
        return backstory
    return f"{backstory}{CITATION_DIRECTIVE}"
