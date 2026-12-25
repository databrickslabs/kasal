"""Keyword sets and regex patterns the intent classifier reads a message with.

These are the vocabulary of the deterministic side of intent detection: the
semantic analysis that is handed to the LLM as facts, and the explicit
single-entity creation guardrail. They hold no behaviour of their own; the rules
that use them live in ``intent_rules``.
"""

# General action verbs — used for multi-step and imperative detection.
# These boost the crew score (not task score). Kept to core verbs only;
# words that overlap with EXECUTE_KEYWORDS or CONFIGURE_KEYWORDS are
# excluded to avoid false signals.
TASK_ACTION_WORDS = {
    "find",
    "search",
    "locate",
    "discover",
    "identify",
    "get",
    "fetch",
    "retrieve",
    "collect",
    "gather",
    "analyze",
    "examine",
    "study",
    "investigate",
    "review",
    "assess",
    "evaluate",
    "compare",
    "contrast",
    "create",
    "make",
    "build",
    "generate",
    "produce",
    "develop",
    "write",
    "compose",
    "draft",
    "prepare",
    "document",
    "calculate",
    "compute",
    "determine",
    "measure",
    "summarize",
    "condense",
    "extract",
    "compile",
    "organize",
    "sort",
    "categorize",
    "classify",
    "check",
    "verify",
    "validate",
    "test",
    "inspect",
    "audit",
    "monitor",
    "track",
    "send",
    "deliver",
    "share",
    "distribute",
    "convert",
    "transform",
    "translate",
    "format",
    "parse",
}

# Agent-related keywords — ONLY explicit agent entity words
# Role descriptors (expert, analyst, etc.) are NOT here; they indicate
# specialisation which is better served by crew generation.
AGENT_KEYWORDS = {
    "agent",
    "assistant",
    "bot",
    "robot",
    "chatbot",
}

# Patterns that indicate explicit single-agent creation intent
AGENT_CREATION_PATTERNS = [
    r"\b(create|make|build|generate|develop)\b.*\b(an?\s+)?(agent|bot|assistant|chatbot)\b",
    r"\b(i need|give me|set up)\b.*\b(an?\s+)?(agent|bot|assistant|chatbot)\b",
]

# Signals that a "create ... agent" message asks for MORE THAN ONE agent, so
# the single-agent guardrail must NOT fire. AGENT_CREATION_PATTERNS use a
# greedy `.*`, so "create 4 agents ... the other agent ..." matched on the
# later SINGULAR occurrence and force-routed a five-topic crew into the
# single-agent generator (it produced one "Swiss Sports News Reporter").
MULTI_AGENT_PATTERNS = [
    r"\bagents\b",  # plural entity
    r"\b(crew|team|squad|panel)\b",  # collective noun
    # explicit count before the entity, digit or spelled out, with a bounded
    # gap so "4 specialized agents" counts but a distant number does not
    r"\b(\d+|two|three|four|five|six|seven|eight|nine|ten)\s+"
    r"(?:\w+\s+){0,3}(agents?|bots?|assistants?)\b",
    # enumeration of distinct roles: "one agent does X, another agent does Y"
    r"\b(another|other|each)\s+(agent|bot|assistant)\b",
]

# Patterns that indicate explicit single-task creation intent.
# "task force"/"task list" are excluded — they connote broader work.
TASK_CREATION_PATTERNS = [
    r"\b(create|add|make|generate|set up)\b\s+(a\s+|an\s+|the\s+|another\s+|new\s+)*task\b(?!\s+(force|list|board))",
    r"\b(i need|give me)\b\s+(a\s+|an\s+|the\s+|another\s+|new\s+)*task\b(?!\s+(force|list|board))",
]

# Multi-step workflow indicators — boost crew score
MULTI_STEP_PATTERNS = [
    r"\bthen\b",  # "research then write then present"
    r",\s*[a-z]+\s+(and|then)\b",  # comma-separated action chain
    r"\band\b.*\b(create|write|build|make|generate|analyze|review|produce|prepare)\b",
    r"\bstep\s*\d+\b",  # "step 1, step 2"
    r"\bfirst\b.*\bthen\b",  # "first X then Y"
    r"\b(after|before|once|finally)\b",  # sequential indicators
]

# Crew-related keywords (includes plan/strategy terms since they're functionally the same)
CREW_KEYWORDS = {
    "team",
    "crew",
    "group",
    "squad",
    "multiple",
    "several",
    "many",
    "workflow",
    "pipeline",
    "process",
    "collaboration",
    "together",
    "plan",
    "planning",
    "strategy",
    "roadmap",
    "blueprint",
    "scheme",
    "approach",
    "design",
    "outline",
    "proposal",
    "framework",
    "architecture",
}

# Execution-related keywords
EXECUTE_KEYWORDS = {
    "execute",
    "run",
    "start",
    "launch",
    "begin",
    "proceed",
    "go",
    "ec",
}

# Configuration-related keywords
CONFIGURE_KEYWORDS = {
    "configure",
    "config",
    "setup",
    "set",
    "change",
    "update",
    "modify",
    "settings",
    "preferences",
    "options",
    "parameters",
    "llm",
    "model",
    "maxr",
    "max",
    "rpm",
    "rate",
    "limit",
    "tools",
    "tool",
    "select",
    "choose",
    "pick",
    "adjust",
    "tune",
    "customize",
    "personalize",
}

# Catalog management keywords (for natural language fallback)
CATALOG_KEYWORDS = {
    "catalog",
    "list",
    "browse",
    "show",
    "view",
    "plans",
    "saved",
    "library",
    "templates",
    "load",
    "open",
    "restore",
    "import",
    "save",
    "store",
    "persist",
    "export",
    "schedule",
    "cron",
    "recurring",
    "automate",
    "timer",
}
