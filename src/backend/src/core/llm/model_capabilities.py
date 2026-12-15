"""What each model actually accepts, as data.

One registry for every per-model difference that changes the REQUEST — not
reasoning alone. "It is an OpenAI-compatible endpoint" is true right up until it
is not: providers disagree about parameter names, shapes, allowed enum values,
which ordinary sampling knobs they refuse outright, and whether thinking text
comes back at all. None of it follows model families, so no regex over a model
name can encode it, and every mismatch is a hard 400 on a real run rather than a
degraded response.

Two consumers, and they must never disagree:

* the transport, which builds the request;
* the API that tells the UI which controls to render — because offering a
  control the endpoint refuses produces a failed run, not a warning. The
  catalogue currently declares NOTHING for 63 seeded models, which is why the
  Edit Model dialog offers `temperature` on claude-opus-5, a model that rejects
  it (a 400 seen in production earlier the same day this was written).

Scope is deliberately open: anything model-specific that a caller must respect
belongs here, added as a field. It began as reasoning-only and was renamed when
sampling refusals landed, because the narrow name was already misleading.

Lives in ``core/llm/`` and not ``services/llm/`` deliberately: the transport
(``core/llm/transport/completion.py``) is the consumer, and ``core`` must never
import ``services`` (see ``src/services/CLAUDE.md`` — that contract is currently
clean for ``core`` and import-linter enforces it). This module is pure data plus
pure lookups: no I/O, no DB, no session.

HOW THE VALUES HERE WERE ESTABLISHED
====================================
Each entry carries a source. Two kinds, and the distinction matters:

* ``measured`` — the endpoint was asked for an invalid value and ENUMERATED its
  own accepted set in the error ("Supported values are: ...", "expected one of
  ...").  That is the strongest evidence available and it is what most entries
  use.
* ``documented`` — a provider doc states it, but the served endpoint was not
  observed confirming it.

The distinction is not pedantry. Provider docs describe the DIRECT API; Kasal
mostly talks to Databricks model serving, which lags and diverges. Both were
checked, and they disagreed:

  * Anthropic's docs give one adaptive effort scale, and the endpoint confirmed
    it exactly: low, medium, high, xhigh, max.
  * OpenAI's docs give ONE reasoning_effort scale. The endpoints report FOUR
    different scales, split by model — gpt-5 rejects "none", gpt-5-1 rejects
    "minimal", and only the 5-2/5-4/5-6 line accepts "xhigh". A single list
    would 400 somewhere no matter which one was chosen.

So: prefer ``measured``, and treat an unlisted value as unsupported rather than
assuming a family default.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum

#: Verified 2026-09-07 against current Databricks and provider documentation;
#: existing measured entries retain their live-endpoint evidence. Kept on every
#: record so a stale entry is legible as
#: stale rather than authoritative.
VERIFIED = "2026-09-07"

ANTHROPIC_THINKING_DOC = (
    "https://platform.claude.com/docs/en/build-with-claude/thinking"
    "#controlling-thinking-display"
)
ANTHROPIC_EFFORT_DOC = "https://platform.claude.com/docs/en/build-with-claude/effort"
ANTHROPIC_EXTENDED_DOC = (
    "https://platform.claude.com/docs/en/build-with-claude/extended-thinking"
)
OPENAI_REASONING_DOC = "https://developers.openai.com/api/docs/guides/reasoning"
DATABRICKS_REASON_DOC = (
    "https://docs.databricks.com/aws/en/machine-learning/model-serving/"
    "query-reason-models"
)


class ReasoningStyle(str, Enum):
    """How this model is ASKED to think."""

    #: `thinking: {"type": "enabled", "budget_tokens": N}` — a token budget.
    TOKEN_BUDGET = "token_budget"  # reasoning-style name, not a credential — nosemgrep: tmp.databricks.auth.hardcoded-secret-assignment
    #: `thinking: {"type": "adaptive"}` + `output_config: {"effort": ...}`. The
    #: model decides depth; effort steers it. Rejects a budget.
    ADAPTIVE_EFFORT = "adaptive_effort"
    #: Top-level `reasoning_effort: "..."`.
    REASONING_EFFORT = "reasoning_effort"
    #: Thinking arrives unprompted in a sibling `reasoning_content` field; there
    #: is nothing to send.
    UNPROMPTED = "unprompted"


#: Sampling parameters a UI might offer, and the transport might send. Named
#: here so "which of these does this model refuse" is answerable as data.
SAMPLING_PARAMS = (
    "temperature",
    "top_p",
    "frequency_penalty",
    "presence_penalty",
    "stop",
)


@dataclass(frozen=True)
class ModelCapability:
    """What one model accepts, and what it gives back.

    Reasoning is the largest part of this today, but not the whole of it: ``refuses``
    carries the ordinary sampling parameters the endpoint rejects, so a UI can
    hide a control instead of offering one that 400s. Measured per model, because
    it does not follow families — claude-sonnet-4-5 accepts temperature and
    top_p while refusing both penalties, and claude-opus-5 refuses all four.
    """

    style: ReasoningStyle
    #: Accepted effort values, in increasing depth. Empty for TOKEN_BUDGET.
    #: PER-MODEL, never per-family: see the module docstring.
    efforts: tuple[str, ...] = ()
    #: Floor the endpoint enforces on a token budget.
    budget_min: int | None = None
    #: True when the budget must stay below `max_tokens` (Anthropic enforces
    #: this: "`max_tokens` must be greater than `thinking.budget_tokens`").
    budget_below_max_tokens: bool = False
    #: Whether the thinking TEXT is retrievable at all. False does not mean the
    #: model does not reason — gpt-5* reasons and bills for it, and simply never
    #: returns the trace over chat completions.
    returns_text: bool = True
    #: What has to be sent for the text to arrive, when it is not automatic.
    text_requires: str | None = None
    #: Sampling parameters this endpoint REJECTS (a 400, not a warning — there is
    #: no drop_params net on this path). Drives both the request builder and
    #: which controls a UI should render.
    refuses: tuple[str, ...] = ()
    #: "measured" (endpoint enumerated its own values) or "documented".
    evidence: str = "measured"
    source: str = ""
    note: str = ""

    def accepts(self, param: str) -> bool:
        """Whether this model accepts sampling parameter ``param``."""
        return param not in self.refuses


# ── Anthropic ───────────────────────────────────────────────────────────────
# Two modes, and which one a model takes does NOT follow the version number:
# opus-4-7 and opus-4-8 are ADAPTIVE despite being "4.x". A regex like
# `claude-(opus|sonnet|haiku)-4-\d` looks right and would send "enabled" to
# those two, which they reject outright.

_ANTHROPIC_ADAPTIVE_EFFORTS = ("low", "medium", "high", "xhigh", "max")

#: Claude 4.1–4.6. Docs call `type: "enabled"` deprecated on 4.6 (requests still
#: succeed) and rejected from 4.7 on.
_MANUAL = ModelCapability(
    style=ReasoningStyle.TOKEN_BUDGET,
    budget_min=1024,
    budget_below_max_tokens=True,
    returns_text=True,
    text_requires='display: "summarized"',
    # Measured: temperature and top_p accepted, both penalties refused.
    refuses=("frequency_penalty", "presence_penalty"),
    evidence="measured",
    source=f"{ANTHROPIC_EXTENDED_DOC} + live endpoint",
    note=(
        "Measured thinking text with budget_tokens=10240, max_tokens=16000: "
        "haiku-4-5 1,867 chars, sonnet-4-5 1,739, opus-4-1 562, opus-4-5 375, "
        "opus-4-6 167, sonnet-4-6 76. Below max_tokens the endpoint 400s with "
        '"`max_tokens` must be greater than `thinking.budget_tokens`".'
    ),
)

#: Claude 4.7+, 5, Fable, Mythos. The endpoint enumerated this exact set when
#: asked for an invalid effort: "expected one of `low`, `medium`, `high`,
#: `xhigh`, `max`" — matching the published scale.
_ADAPTIVE = ModelCapability(
    style=ReasoningStyle.ADAPTIVE_EFFORT,
    efforts=_ANTHROPIC_ADAPTIVE_EFFORTS,
    returns_text=True,
    text_requires='display: "summarized"',
    # Measured: all four sampling knobs refused. This is the family whose
    # `temperature` rejection 400'd real runs before it was gated.
    refuses=("temperature", "top_p", "frequency_penalty", "presence_penalty"),
    evidence="measured",
    source=f"{ANTHROPIC_THINKING_DOC} + {ANTHROPIC_EFFORT_DOC} + live endpoint",
    note=(
        'display defaults to "omitted" on these models, returning thinking '
        "blocks with an EMPTY thinking field plus an encrypted signature — "
        "indistinguishable from a provider that redacts, which is a conclusion "
        "this codebase reached and shipped before opting in. With "
        'display: "summarized": opus-5 1,629 chars, fable-5 255. Effort visibly '
        "changes depth on fable-5: low 48 chars, max 140."
    ),
)

#: Claude Opus 5.5 — the same request shape as _ADAPTIVE, kept as its own record
#: because its evidence is documentation, not a live probe, and because it is
#: stricter than Opus 5: thinking cannot be disabled at any effort, and a forced
#: `tool_choice` ("any"/"tool") is a 400. Kasal sends neither (adaptive requests
#: never carry `disabled`; only the Responses handler forces tool_choice).
_ADAPTIVE_OPUS_5_5 = ModelCapability(
    style=ReasoningStyle.ADAPTIVE_EFFORT,
    efforts=_ANTHROPIC_ADAPTIVE_EFFORTS,
    returns_text=True,
    text_requires='display: "summarized"',
    refuses=("temperature", "top_p", "frequency_penalty", "presence_penalty"),
    evidence="documented",
    source=(
        "https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/"
        f"supported-models + {ANTHROPIC_EFFORT_DOC}"
    ),
    note=(
        "Databricks: accepts low/medium/high/xhigh/max, defaults to medium, "
        "reasoning cannot be disabled. Anthropic: temperature/top_p/top_k removed."
    ),
)

#: Claude Haiku 5.5 — adaptive like Claude 5, but Databricks documents a
#: narrower scale: low, medium (the default) and high, and thinking can be
#: disabled. Measured 2026-12-15: temperature and top_p are refused; adaptive
#: thinking with display "summarized" returns reasoning at high. The endpoint
#: also accepted xhigh and max without error, but neither is documented for
#: this model, so neither is offered.
_ADAPTIVE_HAIKU_5_5 = ModelCapability(
    style=ReasoningStyle.ADAPTIVE_EFFORT,
    efforts=("low", "medium", "high"),
    returns_text=True,
    text_requires='display: "summarized"',
    refuses=("temperature", "top_p", "frequency_penalty", "presence_penalty"),
    evidence="measured",
    source=f"{DATABRICKS_REASON_DOC} + live endpoint",
    note="Databricks: low/medium/high, defaults to medium, thinking can be disabled.",
)

# ── OpenAI GPT-5 line ───────────────────────────────────────────────────────
# FOUR different enums, all measured from the endpoints' own error messages
# ("Supported values are: ..."). Docs give a single superset list; the served
# models do not agree with it or with each other.

_GPT5_NO_TEXT = (
    "Reasons and bills for it — reasoning_tokens scales with effort (320 at "
    "high, 0 at minimal) — but the message carries only "
    "['annotations','content','refusal','role']. Per OpenAI: \"While reasoning "
    "tokens are not visible via the API, they still occupy space in the "
    "model's context window and are billed as output tokens.\" Summaries exist "
    "only on the Responses API; `reasoning: {summary}` is rejected here as an "
    "unknown parameter."
)

#: gpt-5, gpt-5-mini, gpt-5-nano — accept "minimal", reject "none"/"xhigh".
_GPT5_MINIMAL = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("minimal", "low", "medium", "high"),
    returns_text=False,
    text_requires="not retrievable via chat completions",
    # Measured: every sampling knob refused, including `stop`.
    refuses=(
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "stop",
    ),
    evidence="measured",
    source=f"{OPENAI_REASONING_DOC} + live endpoint",
    note=_GPT5_NO_TEXT,
)

#: gpt-5-1 — accepts "none", rejects "minimal" and "xhigh".
_GPT5_NONE = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("none", "low", "medium", "high"),
    returns_text=False,
    text_requires="not retrievable via chat completions",
    # Measured: every sampling knob refused, including `stop`.
    refuses=(
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "stop",
    ),
    evidence="measured",
    source=f"{OPENAI_REASONING_DOC} + live endpoint",
    note=_GPT5_NO_TEXT,
)

#: gpt-5-2, gpt-5-4*, gpt-5-6* — the widest set, including "xhigh".
_GPT5_XHIGH = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("none", "low", "medium", "high", "xhigh"),
    returns_text=False,
    text_requires="not retrievable via chat completions",
    # Measured: every sampling knob refused, including `stop`.
    refuses=(
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "stop",
    ),
    evidence="measured",
    source=f"{OPENAI_REASONING_DOC} + live endpoint",
    note=(
        f"{_GPT5_NO_TEXT} Additionally, gpt-5.6* on OpenAI's own endpoint "
        "rejects reasoning_effort alongside function tools and requires "
        "'none' — see _TOOLS_REJECT_REASONING_EFFORT_RE in transport/completion."
    ),
)

#: gpt-5.5 uses the Responses API and accepts none through xhigh.
_GPT55 = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("none", "low", "medium", "high", "xhigh"),
    returns_text=False,
    text_requires="reasoning summaries are exposed only through the Responses API",
    refuses=(
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "stop",
    ),
    evidence="documented",
    source=OPENAI_REASONING_DOC,
    note="GPT-5.5 defaults to medium reasoning effort and is served through Responses API.",
)

#: The Pro variant deliberately exposes a narrower, higher-effort scale.
_GPT55_PRO = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("medium", "high", "xhigh"),
    returns_text=False,
    text_requires="reasoning summaries are exposed only through the Responses API",
    refuses=(
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "stop",
    ),
    evidence="documented",
    source=OPENAI_REASONING_DOC,
    note="GPT-5.5 Pro defaults to high reasoning effort and is served through Responses API.",
)

#: GPT-6 Astra always reasons and explicitly rejects none/minimal.
_GPT6_ASTRA = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("low", "medium", "high", "xhigh", "max"),
    returns_text=False,
    text_requires="reasoning tokens are internal",
    refuses=(
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "stop",
    ),
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="GPT-6 Astra always reasons; none and minimal are rejected.",
)

# Direct GPT-6 Sol/Luna support disabling reasoning, unlike Astra.
_GPT6_SOL_LUNA = replace(
    _GPT6_ASTRA,
    efforts=("none", "low", "medium", "high", "xhigh", "max"),
    source="https://developers.openai.com/api/docs/models/gpt-6-sol",
    note="Direct GPT-6 Sol/Luna: use Responses for tool calls with reasoning.",
)

#: Databricks-served Sol/Luna. Databricks documents its own scale for these
#: endpoints; it happens to equal the direct API's today, but it is sourced
#: separately so a divergence on either side is a one-record change.
_DATABRICKS_GPT6_SOL_LUNA = replace(
    _GPT6_ASTRA,
    efforts=("none", "low", "medium", "high", "xhigh", "max"),
    source=DATABRICKS_REASON_DOC,
    note=(
        "Databricks GPT-6 Sol/Luna: reasoning_effort none..max, defaults to "
        "medium when omitted. Served through the Responses API."
    ),
)

#: Databricks GPT-6.1 Sol, measured 2026-12-15 on the Responses API (the route
#: Kasal sends it on: Chat Completions refuses function tools alongside
#: reasoning). There it accepts low through max and rejects "none", which the
#: reasoning doc lists; Chat Completions enumerated only low..xhigh.
_DATABRICKS_GPT6_1_SOL = replace(
    _GPT6_ASTRA,
    efforts=("low", "medium", "high", "xhigh", "max"),
    evidence="measured",
    source=f"{DATABRICKS_REASON_DOC} + live endpoint (Responses API)",
    note=(
        "Databricks GPT-6.1 Sol: always reasons; reasoning.effort low..max on "
        "the Responses API, none rejected; temperature and top_p refused."
    ),
)

#: Databricks GPT-6.1 Terra, measured the same way: none through max all
#: accepted with function tools on the Responses API, as documented.
_DATABRICKS_GPT6_1_TERRA = replace(
    _GPT6_ASTRA,
    efforts=("none", "low", "medium", "high", "xhigh", "max"),
    evidence="measured",
    source=f"{DATABRICKS_REASON_DOC} + live endpoint (Responses API)",
    note=(
        "Databricks GPT-6.1 Terra: reasoning.effort none..max on the Responses "
        "API; temperature and top_p refused."
    ),
)

# ── Gemini 3.x on Databricks ────────────────────────────────────────────────

#: Gemini 3.7 rejects "none", "minimal", "xhigh" and "max".
_GEMINI_37 = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("low", "medium", "high"),
    returns_text=True,
    text_requires="reasoning_effort must be set",
    evidence="measured",
    source=f"{DATABRICKS_REASON_DOC} + live endpoint",
    note="Gemini 3.7 defaults to medium and exposes low, medium, and high.",
)

#: Gemini 3.8 has the same effort scale, but its Databricks endpoint rejects
#: temperature entirely. Measured on 2026-09-07: sending the catalogue default
#: returned ``BAD_REQUEST: Model gemini-3.8-flash does not support the
#: temperature parameter.`` before generation began.
_GEMINI_38 = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("low", "medium", "high"),
    returns_text=True,
    text_requires="reasoning_effort must be set",
    refuses=("temperature",),
    evidence="measured",
    source=f"{DATABRICKS_REASON_DOC} + live endpoint",
    note=(
        "Gemini 3.8 defaults to medium, exposes low/medium/high, and rejects "
        "the temperature parameter."
    ),
)

#: Gemini 4 Argon always reasons, and its Databricks endpoint accepts no request
#: to steer it, whatever the reasoning doc says. Measured on 2026-10-23, every
#: value of ``reasoning_effort`` returned 400 ``Unknown name "reasoning_effort"
#: at 'generation_config'`` (so did ``reasoning``); a thinking budget returned
#: "not supported for this model. Use thinking level instead", every
#: thinking-level form then failed on "budget_tokens field is missing", and
#: ``thinking: disabled`` returned "Thinking can't be turned off". Only the
#: endpoint default works, so there is nothing to send. Temperature 400s with
#: "does not support the temperature parameter".
_GEMINI_4_ARGON = ModelCapability(
    style=ReasoningStyle.UNPROMPTED,
    returns_text=False,
    text_requires="reasoning-text availability is not documented",
    refuses=("temperature",),
    evidence="measured",
    source="live endpoint (Databricks reasoning doc lists efforts it rejects)",
    note=(
        "Gemini 4 Argon always reasons at the endpoint default; its Databricks "
        "endpoint rejects reasoning_effort, thinking and temperature."
    ),
)

#: Gemini 4 Neon, Carbon and Hydrogen, served only through Unity Gateway.
#: Probed there 2026-12-15, each answered like Argon: ``reasoning_effort`` 400s
#: with ``Unknown name "reasoning_effort" at 'generation_config'`` and
#: temperature with "does not support the temperature parameter". Function
#: tools work. Only the endpoint's default reasoning is available.
_GEMINI_4_GATEWAY = replace(
    _GEMINI_4_ARGON,
    source="live endpoint via Unity Gateway",
    note=(
        "Gemini 4 Neon/Carbon/Hydrogen always reason at the endpoint default; "
        "the gateway rejects reasoning_effort and temperature."
    ),
)

#: Earlier Gemini 3 endpoints now document minimal as their no-reasoning mode.
_GEMINI_3 = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("minimal", "low", "medium", "high"),
    returns_text=True,
    text_requires="reasoning_effort must be set above minimal",
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="Gemini 3 defaults to low; minimal skips reasoning and returns no reasoning tokens.",
)

# ── Other Databricks reasoning models ──────────────────────────────────────

_GROK = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("low", "medium", "high", "xhigh"),
    returns_text=False,
    text_requires="reasoning tokens are internal",
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="Grok 4.6 always reasons and exposes four effort levels.",
)

#: Grok 4.7, measured 2026-12-15: the same four efforts as 4.6 ("none" is
#: rejected), and temperature and top_p are accepted.
_GROK_4_7 = replace(
    _GROK,
    evidence="measured",
    source=f"{DATABRICKS_REASON_DOC} + live endpoint",
    note="Grok 4.7 always reasons: low, medium, high, xhigh; temperature accepted.",
)

#: DeepSeek V4.1 Flash (1017), served through Unity Gateway. Databricks: low,
#: high, xhigh and max (the default); "none" disables reasoning, "minimal" maps
#: to low and "medium" to high. Temperature accepted (probed 2026-12-15).
_DEEPSEEK_V41_FLASH = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("none", "low", "high", "xhigh", "max"),
    returns_text=False,
    text_requires="reasoning-text availability is not documented",
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="Defaults to max; none disables reasoning.",
)

_DEEPSEEK_DIRECT = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("none", "low", "high", "max"),
    returns_text=True,
    evidence="documented",
    source="https://api-docs.deepseek.com/guides/thinking_mode/",
    note="Defaults to high; none disables thinking. Returns reasoning_content.",
)

_HYBRID_LOW_HIGH_MAX = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("none", "low", "high", "max"),
    returns_text=False,
    text_requires="reasoning-text availability is not documented",
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="Defaults to max; none selects the fast non-reasoning mode.",
)

_ALWAYS_LOW_HIGH_MAX = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("low", "high", "max"),
    returns_text=False,
    text_requires="reasoning-text availability is not documented",
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="Reasoning cannot be disabled; unsupported effort aliases fall back to max.",
)

_INKLING = ModelCapability(
    style=ReasoningStyle.REASONING_EFFORT,
    efforts=("minimal", "low", "medium", "high", "xhigh", "max"),
    returns_text=True,
    evidence="documented",
    source=DATABRICKS_REASON_DOC,
    note="Always reasons; none maps to the lowest tier rather than disabling reasoning.",
)

# ── Models that just tell you ───────────────────────────────────────────────

#: inkling, kimi-k2-7-code. Nothing to send; the text arrives in a sibling
#: `reasoning_content` field. Not documented anywhere findable — observed only.
_UNPROMPTED = ModelCapability(
    style=ReasoningStyle.UNPROMPTED,
    returns_text=True,
    evidence="measured",
    source="live endpoint (no provider doc located)",
    note=(
        "Returns reasoning in a sibling `reasoning_content` field with no "
        "request parameter: inkling 309 chars, kimi-k2-7-code 137. UNVERIFIED "
        "against any provider doc — behaviour observed, not promised."
    ),
)


# ── Routers ─────────────────────────────────────────────────────────────────

#: TypeSafe's Jev Router on OpenRouter: it picks the model AND the reasoning
#: effort per request, so there is nothing to steer and no sampling knob to set.
#: OpenRouter lists it with `supported_parameters: []`.
_JEV_ROUTER = ModelCapability(
    style=ReasoningStyle.UNPROMPTED,
    returns_text=False,
    text_requires="depends on the model the router picks",
    refuses=SAMPLING_PARAMS,
    evidence="documented",
    source="https://openrouter.ai/api/v1/models (typesafe/jev-router)",
    note=(
        "A router, not a model: the effort and sampling settings belong to the "
        "model it chooses. OpenRouter ignores parameters the chosen model does "
        "not support, but Kasal sends none of these."
    ),
)

#: Model-name fragment -> capability. Ordered MOST SPECIFIC FIRST and matched in
#: order, because the names nest: "gpt-5-1" contains "gpt-5", and matching the
#: shorter one first would hand gpt-5-1 an enum that rejects its values.
_CAPABILITIES: tuple[tuple[str, ModelCapability], ...] = (
    # Anthropic adaptive (must precede the manual 4-x entries: "claude-opus-4-8"
    # would otherwise never be reached).
    ("claude-opus-4-7", _ADAPTIVE),
    ("claude-opus-4-8", _ADAPTIVE),
    # Before "claude-opus-5", which is a substring of it.
    ("claude-opus-5-5", _ADAPTIVE_OPUS_5_5),
    ("claude-opus-5", _ADAPTIVE),
    # Sonnet 5.5 measured 2026-12-15 like Sonnet 5: low..max, all four refused.
    ("claude-sonnet-5", _ADAPTIVE),
    ("claude-haiku-5-5", _ADAPTIVE_HAIKU_5_5),
    ("claude-fable-5", _ADAPTIVE),
    ("claude-mythos-5", _ADAPTIVE),
    # Anthropic manual.
    ("claude-opus-4-1", _MANUAL),
    ("claude-opus-4-5", _MANUAL),
    ("claude-opus-4-6", _MANUAL),
    ("claude-sonnet-4-5", _MANUAL),
    ("claude-sonnet-4-6", _MANUAL),
    ("claude-haiku-4-5", _MANUAL),
    # OpenAI reasoning models, longest fragment first.
    # Databricks keys before the bare names they contain ("gpt-6-sol" is a
    # substring of "databricks-gpt-6-sol").
    ("databricks-gpt-6-1-sol", _DATABRICKS_GPT6_1_SOL),
    ("databricks-gpt-6-1-terra", _DATABRICKS_GPT6_1_TERRA),
    ("databricks-gpt-6-sol", _DATABRICKS_GPT6_SOL_LUNA),
    ("databricks-gpt-6-luna", _DATABRICKS_GPT6_SOL_LUNA),
    ("gpt-6-astra", _GPT6_ASTRA),
    ("gpt-6-sol", _GPT6_SOL_LUNA),
    ("gpt-6-luna", _GPT6_SOL_LUNA),
    ("gpt-5-5-pro", _GPT55_PRO),
    ("gpt-5.5-pro", _GPT55_PRO),
    ("gpt-5-5", _GPT55),
    ("gpt-5.5", _GPT55),
    ("gpt-5-6", _GPT5_XHIGH),
    ("gpt-5.6", _GPT5_XHIGH),
    ("gpt-5-4", _GPT5_XHIGH),
    ("gpt-5.4", _GPT5_XHIGH),
    ("gpt-5-2", _GPT5_XHIGH),
    ("gpt-5.2", _GPT5_XHIGH),
    ("gpt-5-1", _GPT5_NONE),
    ("gpt-5.1", _GPT5_NONE),
    ("gpt-5-mini", _GPT5_MINIMAL),
    ("gpt-5-nano", _GPT5_MINIMAL),
    ("gpt-5", _GPT5_MINIMAL),
    # Gemini 4 Argon takes no effort at all; 3.7/3.8 reject minimal; earlier
    # Gemini 3 endpoints accept it.
    ("gemini-4-argon", _GEMINI_4_ARGON),
    ("gemini-4-neon", _GEMINI_4_GATEWAY),
    ("gemini-4-carbon", _GEMINI_4_GATEWAY),
    ("gemini-4-hydrogen", _GEMINI_4_GATEWAY),
    ("gemini-3-8", _GEMINI_38),
    ("gemini-3.8", _GEMINI_38),
    ("gemini-3-7", _GEMINI_37),
    ("gemini-3", _GEMINI_3),
    # Other documented Databricks reasoning endpoints.
    ("deepseek-v4-pro-0813", _HYBRID_LOW_HIGH_MAX),
    ("deepseek-v4-flash-0731", _HYBRID_LOW_HIGH_MAX),
    ("deepseek-v4-1-flash-1017", _DEEPSEEK_V41_FLASH),
    # Keep dated Databricks matches above these direct-API identifiers.
    ("deepseek-flash", _DEEPSEEK_DIRECT),
    ("deepseek-v4-flash", _DEEPSEEK_DIRECT),
    ("deepseek-v4-pro", _DEEPSEEK_DIRECT),
    ("deepseek-v3.1-non-thinking", _DEEPSEEK_DIRECT),
    ("deepseek-v3.1-thinking", _DEEPSEEK_DIRECT),
    # Kimi K3.1 Pro is documented with the same scale as K3.
    ("kimi-k3", _HYBRID_LOW_HIGH_MAX),
    # GLM 5.4: low/high/max, defaults to high, reasoning cannot be disabled.
    ("glm-5-4", _ALWAYS_LOW_HIGH_MAX),
    ("glm-5-3-flash", _ALWAYS_LOW_HIGH_MAX),
    ("glm-5-3", _ALWAYS_LOW_HIGH_MAX),
    ("glm-5-2", _HYBRID_LOW_HIGH_MAX),
    ("grok-4-7", _GROK_4_7),
    ("grok-4-6", _GROK),
    ("inkling", _INKLING),
    # Legacy unprompted model.
    ("kimi-k2-7", _UNPROMPTED),
    ("jev-router", _JEV_ROUTER),
)


def model_capability(model_name: str | None) -> ModelCapability | None:
    """What ``model_name`` accepts, or None when it has no reasoning surface.

    Tolerates the shapes a model name arrives in: a Kasal key
    (``databricks-claude-opus-5``), a provider-prefixed name
    (``openai/gpt-5.6-terra``) and a served name
    (``global.anthropic.claude-opus-5``). Matching is on substrings in the fixed
    order above, so the specific entry always wins.

    None is the safe answer: the caller sends nothing, and a model absent from
    this table behaves exactly as it did before reasoning existed.
    """
    if not model_name:
        return None
    haystack = str(model_name).lower()
    for fragment, capability in _CAPABILITIES:
        if fragment in haystack:
            return capability
    return None


def reasoning_style(model_name: str | None) -> ReasoningStyle | None:
    """The style ``model_name`` uses, or None."""
    capability = model_capability(model_name)
    return capability.style if capability else None


def allowed_efforts(model_name: str | None) -> tuple[str, ...]:
    """The effort values ``model_name`` accepts — empty when it takes none.

    This is what a UI should render as its options. Hardcoding a list in the
    frontend cannot work: there are five distinct scales across the catalogue,
    and offering a value the endpoint refuses is a 400 rather than a warning.
    """
    capability = model_capability(model_name)
    return capability.efforts if capability else ()


def refused_params(model_name: str | None) -> tuple[str, ...]:
    """Sampling parameters ``model_name`` rejects.

    The UI should hide a control for each of these, and the request builder must
    not send them: there is no drop_params net on this path, so what is set IS
    sent and a refused parameter is a 400. Unknown models refuse nothing, which
    preserves the behaviour every model had before this registry existed.
    """
    capability = model_capability(model_name)
    return capability.refuses if capability else ()
