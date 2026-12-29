"""What the user's request asks for — read from its words, before any model call.

Three questions the composer and the chat path answer from the request text
alone: which deliverable it names (``infer_deliverable``), whether a rich surface
is worth a composer call at all (``wants_rich_surface``), and whether the HTML
path owns the turn instead of A2UI (``deck_intent`` / ``html_owned_intent``).

Stdlib only, relative imports only: this module is copied verbatim into every
exported app alongside ``compose.py`` (see that module's design constraints).
"""

from __future__ import annotations

import re
from typing import Optional

# Keyword → deliverable key, ordered by specificity (first match wins). Mirrors
# the UIConfigurator's deliverable types (frontend ``uiConfigShared.ts``).
DELIVERABLE_KEYWORDS = [
    ("flashcard", "flashcards"),
    ("flash card", "flashcards"),
    ("anki", "flashcards"),
    ("quizzes", "quiz"),
    ("quiz", "quiz"),
    # Mindmap keywords MUST precede the bare "map" keyword below, else "mind map"
    # / "concept map" greedily match "map" and mis-route to the geographic map.
    ("mindmap", "mindmap"),
    ("mind map", "mindmap"),
    ("concept map", "mindmap"),
    ("geographic", "map"),
    ("geospatial", "map"),
    ("on a map", "map"),
    ("map", "map"),
    ("album", "album"),
    ("gallery", "album"),
    ("forecast", "forecast"),
    ("forecasting", "forecast"),
    ("projection", "forecast"),
    ("prediction", "forecast"),
    ("sequence diagram", "sequence"),
    ("interaction diagram", "sequence"),
    # "network graph"/"node graph" must precede the bare "graph" so a plain chart
    # request ("bar graph") doesn't route to the node-link Graph.
    ("network graph", "graph"),
    ("node graph", "graph"),
    ("network diagram", "graph"),
    ("dependency graph", "graph"),
    ("relationship graph", "graph"),
    # Board keywords precede "dashboard": a "sprint board" is a Kanban, not a KPI
    # dashboard, and the bare word would otherwise never be reached.
    ("kanban", "kanban"),
    ("sprint board", "kanban"),
    ("task board", "kanban"),
    ("project board", "kanban"),
    ("backlog", "kanban"),
    ("dashboard", "dashboard"),
    ("kpi", "dashboard"),
    ("metric", "dashboard"),
    ("genie", "genie"),
    ("report", "report"),
    ("briefing", "report"),
]


def infer_deliverable(query: str) -> Optional[str]:
    """Best-effort deliverable key from the user's request (first keyword wins).

    Keywords match on WORD BOUNDARIES with a plural 's' tolerated — never as
    raw substrings: "comapare" (a typo), "roadmap" and "heatmap" all contain
    the bare keyword "map", and each opened a geographic-map instant shell for
    a request that never asked for one (the issue-11 class of false frame).
    """
    if not query:
        return None
    lowered = query.lower()
    for keyword, deliverable in DELIVERABLE_KEYWORDS:
        if re.search(r"\b" + re.escape(keyword) + r"s?\b", lowered):
            return deliverable
    return None


# Words in the user's request (or the crew hint) that signal a rich, non-prose
# surface is wanted — used to decide whether to spend a composer LLM call.
RICH_INTENT = (
    "dashboard",
    "kpi",
    "metric",
    "metrics",
    "chart",
    "charts",
    "graph",
    "plot",
    "visualize",
    "visualise",
    "visualization",
    "visualisation",
    "analytics",
    "mindmap",
    "mind map",
    "concept map",
    "quiz",
    "quizzes",
    "trivia",
    "exam",
    "test my",
    "test your",
    "flashcard",
    "flash card",
    "anki",
    "map",
    "geographic",
    "geospatial",
    "forecast",
    "forecasting",
    "projection",
    "predict",
    "prediction",
    "graph",
    "network",
    "sequence diagram",
    "diagram",
    "flowchart",
    "flow chart",
    "timeline",
    "roadmap",
    "funnel",
    "org chart",
    "pyramid",
    "album",
    "gallery",
)


# Intents that the HTML path owns end-to-end (rendered as self-contained
# ```html in chat, with fullscreen + export), so A2UI must NOT compose for them.
# Deck intent: word-boundary anchored, never bare substrings. A prompt that
# merely MENTIONS one of these words ("how do slide-out panels work?") must not
# hijack the turn away from A2UI — html_owned_intent disables ALL of A2UI for
# the turn, so a false positive silently costs the palette deck, charts and
# tables. Branches (each verified against a false-positive battery in
# test_wants_rich_surface):
#   - "presentation", except the architecture sense ("presentation layer") and
#     the formatting sense ("the presentation of this data"); "the presentation"
#     alone stays a deck follow-up ("make the presentation shorter")
#   - slideshow/keynote/PowerPoint/ppt(x), and slide/pitch/sales/investor deck
#     (space, hyphen or joined)
#   - "slides" as a noun — the verb sense is excluded by its trailing particle
#     ("the panel slides in", "revenue slides each summer")
#   - a numbered, spelled-out, possessive or deck-positional single slide
#     ("slide 3", "slide #2", "slide two", "the slide's title", "a closing
#     slide", "on one slide") so deck FOLLOW-UPS stay on the HTML path; bare
#     "a/the slide" is NOT enough ("revenue took a slide") and "slide-"
#     compounds ("slide-out") are excluded
#   - bare "deck" only with a topic preposition ("deck about X") or a
#     making/request verb in the same sentence ("build a deck", "turn this
#     into a deck", "I need a deck") — and never the idiom "on deck"
_DECK_INTENT_RE = re.compile(
    r"(?<!the )\bpresentations?\b(?!\s+layer\b)"
    r"|\bthe\s+presentations?\b(?!\s+(?:layer|of)\b)"
    r"|\bslideshows?\b"
    r"|\bkeynotes?\b"
    r"|\bpower\s*points?\b"
    r"|\bpptx?\b"
    r"|\b(?:slide|pitch|sales|investor)[\s-]*decks?\b"
    r"|\bslides\b(?!\s+(?:in|out|up|down|into|onto|across|over|open|closed|each|every)\b)"
    r"|\bslide\s*#?\s*\d+\b"
    r"|\bslide\s+(?:one|two|three|four|five|six|seven|eight|nine|ten)\b"
    r"|\bslide['\u2019]s\b"
    r"|\b(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth"
    r"|last|next|previous|prev|cover|title|final|closing|opening|intro"
    r"|another|new|one|single|each|every)\s+slides?\b(?!-)"
    r"|(?<!on )\bdecks?\s+(?:about|on|for)\b"
    r"|\b(?:create|make|build|generate|prepare|design|produce|draft|turn|convert"
    r"|need|want|give\s+me|show\s+me|send\s+me|put\s+together)\b"
    r"[^.?!\n]{0,60}?(?<!on )\bdecks?\b",
    re.IGNORECASE,
)
# Diagram intent: diagram/flowchart nouns; an explicit "no diagram" opts out.
# A residual false positive ("explain the architecture diagram") costs only a
# prose turn without A2UI — accepted, unlike the deck branches above.
_DIAGRAM_INTENT_RE = re.compile(
    r"(?<!no )\bdiagrams?\b|\bflow[\s-]*charts?\b", re.IGNORECASE
)


def deck_intent(query: str) -> bool:
    """True when the request asks for a presentation/slides/deck (word-boundary
    matched — see ``_DECK_INTENT_RE``). Also used by the chat directive to decide
    when the rich slide-design template (and the workspace deck palette) apply."""
    return bool(_DECK_INTENT_RE.search(query or ""))


def html_owned_intent(query: str) -> bool:
    """True when the request is for a diagram/slides/presentation — handled by the
    HTML renderer, not A2UI. Used by the chat path to disable A2UI composition
    for these intents (A2UI no longer builds decks or diagrams)."""
    q = query or ""
    return bool(_DECK_INTENT_RE.search(q) or _DIAGRAM_INTENT_RE.search(q))


def wants_rich_surface(text: str, query: str) -> bool:
    """True when a rich surface is worth a composer LLM call: the user (or the
    agent's purpose) asked for one this turn. Intent-driven ONLY.

    A markdown table in the answer used to trigger composition on its own. It
    produced a ``document`` surface that re-laid-out tables the reader had just
    watched stream in — pure duplication under the chat's "never take away what
    the reader saw" rule, for an answer nobody asked to be a surface. Markdown
    tables render fine in chat; a surface has to be requested.

    ``query`` carries the user's request AND (for crew/agent runs) the agent goal
    / crew purpose, so a rich deliverable in the crew goal triggers even when the
    chat prompt itself has no rich-intent keyword."""
    intent = (query or "").lower()
    body = text or ""
    # Yield to an agent-authored diagram: a self-contained ```html/```svg block is
    # rendered directly in chat as a %md-sandbox diagram, so composing an A2UI
    # surface over it would double-render (or replace) the agent's own drawing.
    # An app-owned deliverable must still compose if the model ignored its
    # structured-output instructions and wrote HTML (e.g. an HTML quiz).
    # Real diagrams/decks and unsolicited HTML retain their own renderer.
    app_owned = infer_deliverable(query or "") and not html_owned_intent(query or "")
    if re.search(r"```(?:html|svg)\s*\n", body, re.IGNORECASE) and not app_owned:
        return False
    return any(k in intent for k in RICH_INTENT)
