"""Reasoning knobs on the wire: Anthropic ``thinking`` and ``reasoning_effort``.

Which shape a model's reasoning control takes is a property of the model, and
sending the wrong one is a 400 on a real run — a budget to an adaptive model,
``enabled`` to one that demands ``adaptive``, or ``reasoning_effort`` next to
function tools on a chat endpoint that refuses the pair. The rules live here,
apart from the request plumbing in ``completion``, so the request builder and
the API that tells the UI which control to render read the same answer.
"""

import logging
import re
from collections.abc import Mapping, Sequence

from src.core.llm.model_capabilities import (
    ReasoningStyle,
    allowed_efforts,
    reasoning_style,
)

logger = logging.getLogger(__name__)

# OpenAI's GPT-5.6 line refuses `reasoning_effort` on /v1/chat/completions when
# the request also carries function tools:
#
#   Function tools with reasoning_effort are not supported for gpt-5.6-terra in
#   /v1/chat/completions. To use function tools, use /v1/responses or set
#   reasoning_effort to 'none'.
#
# Every crew agent that has tools hits this as a hard 400, killing the run. The
# remedy is the API's own: send effort "none" on tool-carrying calls. The model's
# tool-free calls keep the configured effort.
#
# Matched by name rather than applied to all reasoning models on purpose — the
# Databricks-served gpt-5* endpoints accept `reasoning_effort` alongside tools,
# and blanket-dropping it there would silently disable reasoning that works.
# An optional provider prefix ("openai/gpt-5.6-terra") is tolerated.
_TOOLS_REJECT_REASONING_EFFORT_RE = re.compile(r"(?:^|/)gpt-5\.6")

# Anthropic models that accept `thinking: {"type": "enabled", "budget_tokens": N}`
# AND return real thinking text. Enumerated per-model rather than by family,
# because the split does NOT follow the version boundary you would expect —
# every entry was probed live 2026-08-05 with max_tokens=16000:
#
#     haiku-4-5    1,867 chars      opus-4-1       562
#     sonnet-4-5   1,739            opus-4-5       375
#     sonnet-4-6      76            opus-4-6       167
#
# EXCLUDED because they reject "enabled" and demand `{"type": "adaptive"}`
# ('"thinking.type.enabled" is not supported for this model. Use
# "thinking.type.adaptive"') — see _THINKING_ADAPTIVE_MODELS.
#
# Note opus-4-7/4-8 sit on the ADAPTIVE side despite being "4.x". A regex like
# `claude-(opus|sonnet|haiku)-4-\d` looks right and is wrong: it would send
# "enabled" to those two and 400 the call. Hence the explicit list.
_THINKING_BUDGET_MODELS = (
    "claude-opus-4-1",
    "claude-opus-4-5",
    "claude-opus-4-6",
    "claude-sonnet-4-5",
    "claude-sonnet-4-6",
    "claude-haiku-4-5",
)

# Models on ADAPTIVE thinking: `{"type": "adaptive", "display": "summarized"}`.
# They reject `type: "enabled"` and take no budget_tokens.
#
# `display` is the whole story, and missing it cost real time here. Per
# platform.claude.com/docs/en/build-with-claude/thinking#controlling-thinking-display
# it defaults to "omitted" on exactly these models, which returns "thinking blocks
# with an empty `thinking` field" — the signature only. Sending `adaptive` WITHOUT
# `display` therefore looks identical to a provider that redacts its reasoning,
# and that is what an earlier version of this code concluded. Opting in returns
# the summary: fable-5 255 chars, opus-5 1,629 (measured 2026-08-05).
#
# opus-4-7 and opus-4-8 are adaptive too but returned 0 even with
# display="summarized", so they are listed for correct REQUEST shape while the
# UI still reports nothing to show for them.
_THINKING_ADAPTIVE_MODELS = (
    "claude-opus-5",
    "claude-sonnet-5",
    "claude-haiku-5-5",
    "claude-fable-5",
    "claude-mythos-5",
    "claude-opus-4-7",
    "claude-opus-4-8",
)


def thinking_mode(model_name: str | None) -> str | None:
    """Which thinking surface ``model_name`` has: "manual", "adaptive" or None.

    Answered from ``core.llm.model_capabilities`` — the measured per-model
    registry — rather than from lists kept here, so the transport, the API that
    tells the UI which control to render, and the request builder can never
    disagree. The cost of disagreement is a 400 on a real run: sending a budget
    to an adaptive model, or `enabled` to one that demands `adaptive`, is
    rejected outright.

    * "manual"   — takes `{"type": "enabled", "budget_tokens": N}` (Claude 4.1–4.6)
    * "adaptive" — takes `{"type": "adaptive"}` plus an effort (Claude 4.7+/5/Fable)
    * None       — no thinking surface; anything sent would be an error
    """
    style = reasoning_style(model_name)
    if style is ReasoningStyle.ADAPTIVE_EFFORT:
        return "adaptive"
    if style is ReasoningStyle.TOKEN_BUDGET:
        return "manual"
    return None


def copied_dict(container: Mapping[str, object], key: str) -> dict[str, object]:
    """A fresh copy of the dict at ``container[key]`` — empty when there is none.

    The request's nested option blocks (``extra_body``, ``output_config``) are
    copied before a key is added, so a dict the caller passed in through
    ``additional_params`` is never mutated behind its back.
    """
    value = container.get(key)
    return dict(value) if isinstance(value, Mapping) else {}


def reasoning_effort_for(
    model: str, configured: str | None, tools: Sequence[object] | None
) -> str | None:
    """The `reasoning_effort` to send for a call carrying ``tools``.

    Returns the configured effort unchanged for every model except the ones
    whose chat-completions endpoint rejects the combination — see
    ``_TOOLS_REJECT_REASONING_EFFORT_RE``, where the API requires "none".

    Sending nothing is NOT the same as sending "none" on those models. They
    apply a reasoning budget by default server-side, so a tool-carrying call
    that simply omits the parameter is still refused:

        400 Function tools with reasoning_effort are not supported for
        gpt-5.6-sol in /v1/chat/completions. To use function tools, use
        /v1/responses or set reasoning_effort to 'none'.

    That killed every chat-mode run on gpt-5.6 with tools attached, even
    though kasal had set no effort at all (the LLM logged
    reasoning_effort=None). Hence the model+tools check runs BEFORE the
    "nothing configured" shortcut: "none" has to be stated explicitly.
    """
    if tools and _TOOLS_REJECT_REASONING_EFFORT_RE.search(str(model).lower()):
        logger.debug(
            "%s rejects reasoning_effort alongside function tools on chat "
            "completions; sending 'none' for this call",
            model,
        )
        return "none"
    return configured


def thinking_for(
    model: str,
    budget_tokens: int | None,
    effort: str | None,
    params: dict[str, object],
) -> dict[str, object] | None:
    """The Anthropic `thinking` block for this call, or None.

    Claude does not take ``reasoning_effort`` ("Extra inputs are not
    permitted"); it takes a ``thinking`` block, and the two generations want
    DIFFERENT shapes. Verified live 2026-08-05 and documented at
    platform.claude.com/docs/en/build-with-claude/thinking plus
    docs.databricks.com/aws/en/machine-learning/model-serving/query-reason-models:

    * MANUAL (Claude 4.1–4.6) — ``{"type": "enabled", "budget_tokens": N}``,
      subject to ``max_tokens > budget_tokens``. Measured: haiku-4-5 1,867
      chars, sonnet-4-5 1,739, opus-4-1 562, opus-4-5 375, opus-4-6 167,
      sonnet-4-6 76.
    * ADAPTIVE (Claude 4.7+, 5, Fable) — ``{"type": "adaptive"}``; "enabled"
      is rejected ('"thinking.type.enabled" is not supported for this model')
      and no budget is accepted. Depth is the model's own decision.

    BOTH need ``display: "summarized"`` to return any text. Per the docs it
    defaults to ``"omitted"`` on Claude Fable 5, Mythos 5, Opus 5, Sonnet 5,
    Opus 4.8 and Opus 4.7, which returns "thinking blocks with an empty
    `thinking` field" — the encrypted ``signature`` alone. Omitting `display`
    is therefore indistinguishable from a provider that redacts its
    reasoning, and that is exactly the wrong conclusion this code reached
    before: opting in yields fable-5 255 chars and opus-5 1,629.

    ``max_tokens`` is raised to clear the budget rather than letting the
    endpoint 400 on an otherwise reasonable configuration.
    """
    lowered = str(model).lower()
    # An ADAPTIVE model's opt-in knob is `thinking_effort`, because it REJECTS
    # a budget. Gating the whole function on a budget therefore made
    # effort-only configuration a silent no-op: no `thinking` block was sent,
    # so `display` defaulted to "omitted", the reply carried an encrypted
    # signature with an empty `thinking` field, and this code reported it as
    # redacted — a summary the user was entitled to, shown as a placeholder.
    #
    # On an adaptive model we ask for the summary even with NOTHING configured.
    # It reasons regardless — probed live 2026-08-05, an unconfigured request
    # still comes back with a signed reasoning block — so `display` only
    # decides whether we can SEE work already being paid for. Requesting it is
    # not the same as turning thinking on, and no model config seeds a
    # thinking default, so without this every adaptive Claude shows the
    # redaction placeholder out of the box. Manual-mode models still require
    # an explicit budget: there, `thinking` genuinely enables the feature and
    # consumes part of `max_tokens`.
    if any(name in lowered for name in _THINKING_ADAPTIVE_MODELS):
        _apply_adaptive_effort(model, effort, params)
        return {"type": "adaptive", "display": "summarized"}

    # Manual mode with only an effort set: the number IS the depth here, and
    # effort is not part of this model's surface. A model on neither list is
    # not Anthropic — `thinking` is not part of its surface at all.
    has_budget = budget_tokens is not None and budget_tokens > 0
    if not has_budget or not any(name in lowered for name in _THINKING_BUDGET_MODELS):
        return None

    budget = int(budget_tokens or 0)
    _make_room_for_budget(params, budget)
    return {
        "type": "enabled",
        "budget_tokens": budget,
        "display": "summarized",
    }


def _apply_adaptive_effort(
    model: str, effort: str | None, params: dict[str, object]
) -> None:
    """Set an adaptive model's depth: ``output_config: {"effort": ...}``.

    A sibling of `thinking`, not a key inside it, so it goes onto ``params``.
    Validated against THIS model's own accepted set, not a global list: the
    scales differ per model, so a value that is valid for one Anthropic model
    can 400 on another.
    """
    accepted = allowed_efforts(model)
    wanted = (effort or "").strip().lower()
    if wanted and wanted in accepted:
        body = copied_dict(params, "extra_body")
        output_config = copied_dict(body, "output_config")
        output_config["effort"] = wanted
        body["output_config"] = output_config
        params["extra_body"] = body
    elif wanted:
        logger.debug(
            "Ignoring effort %r for %s; it accepts %s", effort, model, accepted
        )


def _make_room_for_budget(params: dict[str, object], budget: int) -> None:
    """Raise the output cap to clear ``budget``: the endpoint wants max > budget."""
    cap = params.get("max_tokens") or params.get("max_completion_tokens")
    if cap is None:
        params["max_tokens"] = budget + 4096
    elif isinstance(cap, (int, float)) and cap <= budget:
        params["max_tokens"] = budget + 4096
        params.pop("max_completion_tokens", None)
