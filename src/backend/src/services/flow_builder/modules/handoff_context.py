"""The text a flow crew is given about the crews before it.

A crew that follows another one works from what it produced, so that output goes
into its task descriptions: whole when it fits the agent's model, shortened with
a notice when it does not. After an AND join every branch is included, not only
the first.

One exception. A Power BI step hands its data to the next tool directly (see
``flow_chain_inputs``), and repeating hundreds of kilobytes of it in the prompt
made the model time out. An output that the task's own tool holds is replaced by
a pointer to the tool input it is in. Every other task gets the text: an agent
without that tool has no other way to read it.
"""

import re
from collections.abc import Sequence
from typing import Optional

from src.core.logger import LoggerManager
from src.core.text_clip import clip, fair_shares
from src.services.flow_builder.modules.flow_chain_inputs import tool_input_holding
from src.services.flow_builder.modules.flow_final_answer import extract_final_answer

logger = LoggerManager.get_instance().flow

#: An output this short is always given in full, even when a tool holds it too.
SHORT_OUTPUT_CHARS = 2_000

#: The part of the model's input the earlier outputs may take. The rest is for
#: the system prompt, the tools, the agent's own work and a safety margin.
INPUT_SHARE = 0.6

#: Below the usual 4, so an estimate errs on the side of fitting.
CHARS_PER_TOKEN = 3.5

#: The least room given, for a model whose configured output limit leaves no input.
MIN_BUDGET_CHARS = 8_000

#: What either harness reads as a ``{placeholder}``. CrewAI's names may have
#: hyphens, Kasal's may not, so this is the wider of the two.
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_\-]*)\}")


def handoff_budget(context_window: int, max_output: int) -> int:
    """How many characters of earlier output fit a model with these token limits."""
    available = context_window - max_output
    return max(int(int(available * INPUT_SHARE) * CHARS_PER_TOKEN), MIN_BUDGET_CHARS)


def previous_outputs(results: Sequence[object]) -> list[str]:
    """The final answer of each crew the method received, in the flow's order."""
    answers = (extract_final_answer([result]) for result in results if result)
    return [answer for answer in answers if answer]


def literal_placeholders(outputs: Sequence[str]) -> dict[str, object]:
    """Crew inputs that keep every ``{name}`` in ``outputs`` as it is written.

    A task description is a template, and an earlier output put into it can hold
    code or a URL pattern such as ``/users/{id}``. CrewAI fails the crew on a name
    it has no input for. Each name maps to itself here, so it is replaced by the
    same text. Put the flow's own inputs over these: a real value wins.
    """
    names = {name for output in outputs for name in _PLACEHOLDER.findall(output)}
    return {name: f"{{{name}}}" for name in sorted(names)}


def _held_inputs(
    outputs: Sequence[str], tools: Sequence[object]
) -> list[Optional[str]]:
    """For each output, the tool input that holds it, or None to give the text.

    A tool input takes one output. When several branches produced data for the
    same one, only one of them got in, so all of them are given as text.
    """
    held = [
        tool_input_holding(tools, output) if len(output) > SHORT_OUTPUT_CHARS else None
        for output in outputs
    ]
    return [name if held.count(name) == 1 else None for name in held]


def _pointer(size: int, tool_input: str) -> str:
    return (
        f"{size:,} chars of data are pre-loaded into your tool's {tool_input} "
        f"parameter. Call the tool without passing {tool_input} — it already has "
        f"the data."
    )


def previous_outputs_context(
    outputs: Sequence[str], tools: Sequence[object], budget: int
) -> str:
    """What to append to a task's description: every earlier output, within ``budget``.

    ``tools`` are the tools of the agent that runs the task.
    """
    if not outputs:
        return ""
    held = _held_inputs(outputs, tools)
    shares = fair_shares(
        [0 if name else len(output) for output, name in zip(outputs, held)], budget
    )
    parts = []
    for number, (output, name, share) in enumerate(zip(outputs, held, shares), 1):
        title = "Context from previous step"
        if len(outputs) > 1:
            title += f" ({number} of {len(outputs)})"
        if name:
            parts.append(f"\n\n{title}: {_pointer(len(output), name)}")
            continue
        if share < len(output):
            logger.warning(
                "✂️ %s: %d of %d chars fit the model's input", title, share, len(output)
            )
        parts.append(f"\n\n{title}:\n{clip(output, share)}")
    context = "".join(parts)
    logger.info(
        "📤 Context injection: %d chars in task description (%d output(s), %d chars)",
        len(context),
        len(outputs),
        sum(len(output) for output in outputs),
    )
    return context
