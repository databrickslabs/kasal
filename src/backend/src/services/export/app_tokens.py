"""Values the exporter derives from the crew itself for the template's ``{{TOKEN}}``s.

The app's name and input key, what the crew is for, which A2UI surface suits
it, and the example prompts its empty state offers — all read from THIS crew's
agents and tasks, since crews are generated dynamically and no static value
would fit them.
"""

import json
import re
from typing import List, Mapping, Sequence, Set

Item = Mapping[str, object]


def _text(item: Item, *fields: str) -> str:
    """The first non-empty of ``fields`` on ``item``, stripped."""
    for field in fields:
        value = item.get(field)
        if value:
            return str(value).strip()
    return ""


def _embeddable(text: str) -> str:
    """Safe to embed in a triple-quoted Python string."""
    return text.replace('"""', "'''").replace("\\", " ")


def app_name(crew_name: str) -> str:
    """Databricks App name: lowercase, hyphenated, 2-30 chars, no edge hyphens."""
    slug = re.sub(r"[^a-z0-9]+", "-", crew_name.lower()).strip("-")
    if not slug or not slug[0].isalpha():
        slug = f"agent-{slug}".strip("-")
    slug = slug[:30].strip("-")
    return slug or "agent-crew"


_PLACEHOLDER = re.compile(r"\{(\w+)\}")


def detect_input_key(agents: Sequence[Item], tasks: Sequence[Item]) -> str:
    """Infer the crew input key from ``{placeholder}`` tokens, default ``topic``."""
    scan = [
        (tasks, ("description", "expected_output")),
        (agents, ("goal", "backstory", "role")),
    ]
    for collection, fields in scan:
        for item in collection:
            for field in fields:
                match = _PLACEHOLDER.search(str(item.get(field) or ""))
                if match:
                    return match.group(1)
    return "topic"


def crew_purpose(display_name: str, tasks: Sequence[Item]) -> str:
    """A short description of what the crew does, for the conversation layer."""
    parts = [display_name]
    for task in tasks:
        text = _text(task, "description", "expected_output")
        if text:
            parts.append(text)
    # Keep it safe to embed in a triple-quoted Python string and bounded.
    return _embeddable(" ".join(parts))[:600]


# Keyword -> preferred A2UI surface kind. Ordered: first match wins.
A2UI_KEYWORDS = [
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


def a2ui_hint(crew_data: Item, tasks: Sequence[Item]) -> str:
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
    for words, kind in A2UI_KEYWORDS:
        if any(w in haystack for w in words):
            return _embeddable(f"Prefer surfaceKind '{kind}'.")
    if any(t.get("output_pydantic") or t.get("output_json") for t in tasks):
        return "The output is structured data; prefer a 'dashboard' with Table/Chart/KeyValue."
    return ""


def _prompt_from(task: Item) -> str:
    """A task's first sentence as a one-line prompt, or "" when it is unusable."""
    text = _text(task, "description", "expected_output")
    if not text:
        return ""
    # First sentence, collapsed to a single line.
    text = re.split(r"(?<=[.!?])\s", text.replace("\n", " "))[0].strip()
    text = re.sub(r"\s+", " ", text)
    if not text or "{" in text or "}" in text or len(text) < 12:
        return ""
    if len(text) > 100:
        text = text[:100].rsplit(" ", 1)[0].strip() + "…"
    return text


def starter_prompts(tasks: Sequence[Item]) -> str:
    """JSON array of crew-relevant example prompts for the UI empty state.

    Derived from the crew's own task descriptions so the suggestions reflect
    what THIS crew actually does (crews are generated dynamically, so static
    examples would be misleading). Each prompt is the first sentence of a
    task, cleaned to a single line and dropped if it contains template
    placeholders. Returns a JSON array literal (possibly "[]") that is safe
    to inline directly into the React source.
    """
    prompts: List[str] = []
    seen: Set[str] = set()
    for task in tasks:
        text = _prompt_from(task)
        if not text or text.lower() in seen:
            continue
        seen.add(text.lower())
        prompts.append(text)
        if len(prompts) >= 3:
            break
    return json.dumps(prompts, ensure_ascii=False)
