"""The tools an exported Databricks App can run standalone, and how they render.

Each tool the crew uses becomes a factory in the app's ``TOOL_MAP`` (its
non-secret config baked in), an import line, the extra deps and env vars it
needs, and — for self-contained implementations — a file shipped under
``tools/``. A tool with no standalone implementation is reported, never dropped
silently.
"""

import logging
from pathlib import Path
from typing import (
    Dict,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Required,
    Sequence,
    Tuple,
    TypedDict,
)

import aiofiles

from .app_mcp import mcp_token_keys
from .runtime_vendor import rewrite_import_root
from .secret_hints import SECRET_KEY_HINTS

logger = logging.getLogger(__name__)

#: The CrewAI version a CrewAI bundle pins, EXACTLY as the platform pins it in
#: ``src/backend/pyproject.toml``. An exported app that resolves a different
#: version is no longer the app that was tested here, and this bundle ships no
#: uv.lock to stop it drifting — the pin is the whole guarantee. A test asserts
#: the two stay equal.
CREWAI_PIN = "1.15.54"

# Standalone tool implementations bundled into the app (no Kasal `src.*` deps).
BUNDLED_TOOLS_DIR = Path(__file__).parent / "templates" / "_app_bundled_tools"
# Kasal's runtime tool implementations (some are self-contained). Flat since
# tools moved to services — there is no custom/ subdirectory any more.
CUSTOM_TOOLS_DIR = Path(__file__).parent.parent / "tools"

#: How a tool is reproduced inside the app. ``import`` and ``class`` are Python
#: keywords, hence the functional form.
#:   import      — import line for the tool class
#:   class       — the class name to instantiate
#:   config_keys — non-secret config keys baked into the factory from the crew's
#:                 tool config (api keys/secrets are NEVER baked; they come via env)
#:   env         — env vars the tool needs (surfaced in `.env.example` + app.yaml)
#:   deps        — extra pip deps beyond the template's base set
#:   bundle      — (filename, source) self-contained impl to ship under `tools/`;
#:                 source is "bundled" (BUNDLED_TOOLS_DIR) or "custom" (CUSTOM_TOOLS_DIR)
#:   special     — custom factory builder key (e.g. "genie")
#:   api_key_env — the env var the EXPORTED app passes as the tool's ``api_key``.
#:                 Kasal's tools never read keys from the environment themselves
#:                 (one Kasal process serves many workspaces); a standalone app
#:                 is single-tenant, so its own env is the right source there.
ToolSpec = TypedDict(
    "ToolSpec",
    {
        "import": Required[str],
        "class": Required[str],
        "config_keys": List[str],
        "env": List[str],
        "deps": List[str],
        "bundle": Tuple[str, str],
        "special": str,
        "api_key_env": str,
    },
    total=False,
)

# Tools we can faithfully reproduce inside a standalone Databricks App, keyed by
# the tool's Kasal title (what `config/agents.yaml` carries).
BUNDLEABLE_TOOLS: Dict[str, ToolSpec] = {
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
TOOL_ALIASES = {
    "DallETool": "Image Generation Tool",
    "Dall-E Tool": "Image Generation Tool",  # crews saved before the rename
    "GmailTool": "Gmail",
}


class ToolMap(NamedTuple):
    """The rendered ``TOOL_MAP`` entries, and the tools that could not be mapped."""

    text: str
    unsupported: List[str]


def _lines(lines: Sequence[str]) -> str:
    return ("\n".join(lines) + "\n") if lines else ""


def spec_for(title: str) -> Optional[ToolSpec]:
    """Return the bundle spec for a tool title (resolving class-name aliases)."""
    return BUNDLEABLE_TOOLS.get(title) or BUNDLEABLE_TOOLS.get(
        TOOL_ALIASES.get(title, "")
    )


def _usable_specs(tools: Sequence[str], include_custom: bool) -> List[ToolSpec]:
    """Specs of the crew's tools the app can carry.

    Bundled (custom) tools are only importable when bundling is enabled.
    """
    specs = []
    for tool in tools:
        spec = spec_for(tool)
        if spec and (include_custom or not spec.get("bundle")):
            specs.append(spec)
    return specs


def tool_imports(tools: Sequence[str], include_custom: bool) -> str:
    imports: List[str] = []
    for spec in _usable_specs(tools, include_custom):
        if spec["import"] not in imports:
            imports.append(spec["import"])
    return _lines(imports)


def clean_config(
    cfg: Mapping[str, object], allowed: Sequence[str]
) -> Dict[str, object]:
    """Keep only allowed, non-secret, non-empty config keys for a factory."""
    clean: Dict[str, object] = {}
    for key in allowed:
        if key not in cfg:
            continue
        if any(hint in key.lower() for hint in SECRET_KEY_HINTS):
            continue
        value = cfg[key]
        if value in (None, "", [], {}):
            continue
        clean[key] = value
    return clean


def _genie_expr(cls: str, cfg: Mapping[str, object]) -> str:
    """GenieTool: the crew's space is the default, ``GENIE_SPACE_ID`` overrides it."""
    space = cfg.get("space_id") or cfg.get("spaceId") or ""
    if isinstance(space, list):
        space = space[0] if space else ""
    kwargs = [f'space_id=os.environ.get("GENIE_SPACE_ID") or {space!r}']
    rows = cfg.get("max_result_rows")
    if isinstance(rows, int) and rows > 0:
        kwargs.append(f"max_result_rows={rows}")
    return f"{cls}({', '.join(kwargs)})"


def factory_expr(title: str, spec: ToolSpec, cfg: Mapping[str, object]) -> str:
    """Build the tool constructor call, baking in the crew's non-secret config."""
    cls = spec["class"]
    if spec.get("special") == "genie":
        return _genie_expr(cls, cfg)
    # SerperDevTool: Kasal stores the search kind as `endpoint_type`.
    if title == "SerperDevTool" and cfg.get("endpoint_type") in ("search", "news"):
        cfg = {**cfg, "search_type": cfg["endpoint_type"]}
    clean = clean_config(cfg, spec.get("config_keys", []))
    args = [f"**{clean!r}"] if clean else []
    if spec.get("api_key_env"):
        args.insert(0, f'api_key=os.environ.get("{spec["api_key_env"]}")')
    return f"{cls}({', '.join(args)})"


def tool_map(
    tools: Sequence[str],
    tool_configs: Mapping[str, object],
    include_custom: bool,
) -> ToolMap:
    lines: List[str] = []
    unsupported: List[str] = []
    for tool in tools:
        spec = spec_for(tool)
        raw = tool_configs.get(tool)
        cfg: Mapping[str, object] = raw if isinstance(raw, Mapping) else {}
        if spec and (include_custom or not spec.get("bundle")):
            # Key by the title the crew's agents.yaml carries.
            lines.append(f'    "{tool}": lambda: {factory_expr(tool, spec, cfg)},')
        else:
            # Not reproducible standalone (Kasal-internal tool). Flag it
            # rather than emit a call that NameErrors at runtime.
            unsupported.append(tool)
            lines.append(
                f'    # "{tool}": unsupported standalone — attach via MCP '
                f"or add an implementation under tools/."
            )
    return ToolMap(_lines(lines), unsupported)


def extra_deps(
    tools: Sequence[str],
    include_custom: bool,
    has_mcp: bool = False,
    runtime: str = "kasal",
) -> str:
    deps: List[str] = []
    for spec in _usable_specs(tools, include_custom):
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
        deps.append(f'"crewai=={CREWAI_PIN}"')
    return _lines([f"    {dep}," for dep in dict.fromkeys(deps)])


def env_keys(
    tools: Sequence[str],
    mcp_servers: Optional[Sequence[Mapping[str, object]]] = None,
) -> str:
    keys: List[str] = []
    for tool in tools:
        spec = spec_for(tool)
        if spec:
            keys.extend(spec.get("env", []))
    # Third-party (non-Databricks-managed) MCP servers need their own token.
    keys.extend(mcp_token_keys(mcp_servers))
    lines = [f"# {key}=" for key in dict.fromkeys(keys)]
    return _lines(lines) or "# (none required for this crew)\n"


async def _read_tool_source(tool_path: Path) -> Optional[str]:
    try:
        async with aiofiles.open(tool_path, "r", encoding="utf-8") as f:
            return await f.read()
    except FileNotFoundError:
        logger.warning("Bundled tool source missing: %s", tool_path)
    except (OSError, UnicodeDecodeError) as exc:
        logger.warning("Could not read bundled tool %s: %s", tool_path.name, exc)
    return None


async def bundle_tool_files(tools: Sequence[str]) -> List[Dict[str, str]]:
    """Emit self-contained impls for the bundled tools the crew uses.

    Their ``src.`` imports are re-rooted onto the vendored runtime, exactly
    as the runtime's own files are. Without this, ``perplexity_tool.py``
    shipped with a live ``from src.services.tools.base import BaseTool`` —
    a module that does not exist in a standalone app, so the tool raised
    ImportError on first use in every export that carried it.
    """
    files: List[Dict[str, str]] = []
    emitted: set[str] = set()
    for tool in tools:
        spec = spec_for(tool)
        bundle = spec.get("bundle") if spec else None
        if not bundle or bundle[0] in emitted:
            continue
        filename, source = bundle
        base = BUNDLED_TOOLS_DIR if source == "bundled" else CUSTOM_TOOLS_DIR
        code = await _read_tool_source(base / filename)
        if code is None:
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
