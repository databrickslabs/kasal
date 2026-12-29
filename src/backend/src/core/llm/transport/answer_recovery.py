"""Getting an answer out of a call that did not end with one.

Two ways a tool loop finishes without answer text, and what each does about it:

* the content came back empty while the model wrote its deliverable into the
  reasoning channel (``answer_or_recover``) — salvage it, or say loudly why
  there is nothing;
* the round or wall-clock budget ran out mid-research
  (``answer_within_budget``) — one last tool-less call, so what the agent
  gathered still becomes an answer instead of an exception.

Both read per-call state (``_reasoning_text``, ``_finish_reason``) that only the
LLM holds, so the budget path takes the LLM through ``WrapUpHost``.
"""

import logging
from collections.abc import Mapping
from typing import Protocol

from .budget import partial_from_reasoning
from .exceptions import ExecutionBudgetExceededError
from .response_parsing import answer_from_reasoning

logger = logging.getLogger(__name__)


class WrapUpHost(Protocol):
    """The slice of the LLM the budget wrap-up reads and drives."""

    @property
    def _reasoning_text(self) -> str: ...

    @property
    def _finish_reason(self) -> str | None: ...

    def _wrapup_call(
        self,
        conversation: list[dict[str, object]],
        error: Exception,
        *,
        direct: bool,
    ) -> str: ...


def answer_within_budget(
    llm: WrapUpHost, error: Exception, conversation: list[dict[str, object]]
) -> str:
    """One last tool-less call, so a spent budget still yields an answer.

    Raising discarded everything the agent had gathered — for a run eleven
    searches deep, the worst available outcome. crewAI
    (``handle_max_iterations_exceeded``) and LangChain
    (``early_stopping_method="generate"``) both spend one call here instead.

    No tools are passed, so the round loop returns immediately and cannot
    recurse. Three outcomes, in order of preference:

    1. The wrap-up answers — that text is the answer.
    2. It ran out of OUTPUT tokens while still deliberating (observed on a
       25-round research task: 8,192 completion tokens, the compiled list
       sitting in the reasoning channel, content empty) — one more call,
       told not to deliberate. Models that then write into ``content``
       answer here; the rest reach step 3.
    3. Neither produced answer text — the budget error is raised as before,
       now carrying the wrap-up's REASONING as its partial when there is
       any. It is the model's own draft of the answer, and a Task with
       ``on_budget_exceeded='degrade'`` keeps it, annotated, instead of the
       run dying with nothing after every search succeeded.
    """
    text = llm._wrapup_call(conversation, error, direct=False)
    draft, why = llm._reasoning_text, llm._finish_reason
    if not text and why == "length":
        logger.warning(
            "wrap-up after %s ran out of output tokens before writing an "
            "answer; retrying once, told to answer directly",
            error,
        )
        text = llm._wrapup_call(conversation, error, direct=True)
        # Keep whichever attempt drafted more; the retry may think less.
        if len(llm._reasoning_text or "") > len(draft or ""):
            draft, why = llm._reasoning_text, llm._finish_reason
    if not text:
        _carry_reasoning_as_partial(error, draft, why)
        raise error
    logger.warning("budget spent (%s); answered from what was gathered", error)
    return text


def _carry_reasoning_as_partial(
    error: Exception, draft: str | None, finish_reason: str | None
) -> None:
    """Attach the wrap-up's reasoning to the budget error as its partial."""
    recovered = partial_from_reasoning(draft, finish_reason)
    if recovered and isinstance(error, ExecutionBudgetExceededError):
        error.partial = "\n\n".join(p for p in (error.partial, recovered) if p)
        logger.warning(
            "wrap-up after %s produced no answer text; carrying %d chars "
            "of its reasoning as the partial answer",
            error,
            len(recovered),
        )


def answer_or_recover(
    content: str,
    usage: Mapping[str, object] | None,
    reasoning: str,
    *,
    model: str,
    finish_reason: str | None,
) -> str:
    """The answer, salvaged from the reasoning channel if it went there.

    An endpoint that returns ``content=None`` while writing the deliverable
    into ``reasoning_content`` used to yield an empty string that travelled
    all the way to a task result and reported SUCCESS. Downstream that is
    indistinguishable from "the model had nothing to say": the structured
    output failed to parse, no field reached flow state, and a router
    condition over it evaluated False with nothing anywhere saying why.

    Observed on a self-hosted vLLM endpoint — 1,255 completion tokens, empty
    content, and a complete valid JSON answer sitting in the reasoning.

    Recovery is conservative (see ``answer_from_reasoning``): only a clearly
    delimited payload counts. When there is nothing to salvage the answer
    stays empty, but says so loudly rather than passing silently.
    """
    if content:
        return content

    recovered = answer_from_reasoning(reasoning)
    if recovered:
        logger.warning(
            "[llm] %s returned empty content; recovered %d chars of answer "
            "from the reasoning channel. The model did not close its "
            "thinking block.",
            model,
            len(recovered),
        )
        return recovered

    produced = (usage or {}).get("completion_tokens") or 0
    if finish_reason == "length":
        # A DIFFERENT failure, and the only one the caller can act on:
        # generation stopped because the output allowance ran out, not
        # because the model had nothing to say. Reasoning tokens count
        # against max_output_tokens, so a thinking model can spend the whole
        # budget deliberating and be cut off mid-sentence before writing a
        # word of answer. Observed at 8,192 completion tokens against an
        # 8,192 cap with 35,606 chars of reasoning and no content.
        logger.error(
            "[llm] %s ran out of output budget: stopped at %s completion "
            "tokens (finish_reason=length) with %d chars of reasoning and "
            "no answer. Raise this model's max_output_tokens, or give it "
            "less to do. Note that reasoning counts against that budget.",
            model,
            produced,
            len(reasoning),
        )
    elif produced or reasoning:
        logger.error(
            "[llm] %s produced NO answer: content empty, %s completion "
            "tokens, %d chars of reasoning, and nothing salvageable in it. "
            "Callers will see an empty result.",
            model,
            produced,
            len(reasoning),
        )
    return ""
