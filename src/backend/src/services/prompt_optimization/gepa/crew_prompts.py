"""The prompts a CREW optimization run sends, and the GEPA settings it runs with.

Pure text and data — no I/O and no state — so ``crew_runner`` reads as the
outline of a run while the exact wording, which the judge's behaviour depends
on, stays in one reviewable place. Every string here is load-bearing: the
comments say which observed failure each rule exists to prevent.
"""

import uuid
from typing import Dict, List, Sequence

from src.core.text_clip import clip

Messages = List[Dict[str, str]]

#: How much of a deliverable a judge reads. At 6,000 characters it graded the
#: first pages of a report and marked the rest as missing, so the optimizer was
#: rewarded for putting everything on page one.
JUDGED_CHARS = 60_000


def requirement_distillation_messages(notes: Sequence[str]) -> Messages:
    """Turn raw human review notes into a clean, testable requirements checklist.

    Verified live: a 30B judge fed the raw complaint sentences ("it is giving
    french side...") as checklist items failed EVERY mark by quoting the
    requirement itself as evidence; the same judge with cleanly phrased
    requirements graded a compliant answer 0.96 and a Geneva-containing one 0.60
    with correct verbatim quotes. One cheap call per run.
    """
    return [
        {
            "role": "system",
            "content": (
                "You convert raw human review notes about an "
                "AI crew's answers into a clean requirements "
                "checklist for FUTURE answers.\n"
                "- Merge duplicate and overlapping notes into "
                "one requirement.\n"
                "- Phrase each as a positive, testable "
                "requirement about the answer content.\n"
                "- Notes describing one-off failures (e.g. "
                "'nothing delivered') become a standing "
                "requirement only if sensible.\n"
                "- Output ONLY numbered lines 'R1. ...', "
                "'R2. ...' — at most 5 requirements, nothing "
                "else."
            ),
        },
        {
            "role": "user",
            "content": "\n".join(f"- {r}" for r in notes),
        },
    ]


def reference_answer_messages(objective: str, rubric: str) -> Messages:
    """Ask the judge for its OWN answer before it has seen any candidate.

    ANSWER-FIRST JUDGING: a reference-free judge is measurably exploitable by an
    optimizer, and committing to a reference first cut the false-positive rate
    0.719 -> 0.012 (arXiv:2607.05904).
    """
    return [
        {
            "role": "system",
            "content": (
                "You are establishing the GROUND TRUTH used "
                "to grade an AI crew's work. You have NOT "
                "seen any candidate answer and must not ask "
                "for one.\n"
                "Write, in at most 400 words:\n"
                "1. The answer YOU would give for the "
                "objective below, at the level of detail the "
                "expectations demand.\n"
                "2. Then a short 'MUST INCLUDE:' list of the "
                "concrete, checkable things any acceptable "
                "answer has to contain (specific facts, "
                "scope, structure).\n"
                "Output nothing else."
            ),
        },
        {
            "role": "user",
            "content": (
                f"Objective: {objective}\n\n" f"Per-task expectations:\n{rubric}"
            ),
        },
    ]


def checklist_judge_messages(
    rubric: str, requirements: Sequence[str], text: str
) -> Messages:
    """Grade an answer requirement by requirement (PASS/FAIL), then base quality.

    CHECKLIST mode: per-requirement PASS/FAIL gives GEPA a gradient to climb —
    the all-or-nothing harsh grader produced a flat 0.0 landscape where a fully
    compliant candidate could only ever TIE the baseline. The verbatim-quote
    rule counters judge hallucination (observed live: a FAIL claiming Geneva
    rows in an answer containing none), and the objective line is deliberately
    withheld — the crew's own task text may contradict the human requirements
    (it said "cities like Zurich, Geneva" while the human demanded German-side
    only).

    This mode is deliberately NOT answer-first: it already grades against
    ground truth (the distilled HUMAN requirements), which beats a judge-written
    reference. And a reference derived from the objective would reintroduce
    exactly the contradiction the withheld objective avoids.
    """
    req_lines = "\n".join(f"R{i + 1}. {r}" for i, r in enumerate(requirements))
    return [
        {
            "role": "system",
            "content": (
                "You are grading an AI crew's final deliverable "
                "against a numbered requirements checklist distilled "
                "from human review of PREVIOUS answers.\n"
                "Rules:\n"
                "- Judge ONLY the answer shown below. Failures of "
                "previous answers are irrelevant.\n"
                "- Each requirement states what the human demanded "
                "(sometimes phrased as a complaint about an older "
                "answer); decide whether THIS answer satisfies it.\n"
                "- For EACH requirement output one line: "
                "'R<n>: PASS' or 'R<n>: FAIL — ' followed by a "
                "VERBATIM quote from the answer proving the "
                "violation.\n"
                "- If you cannot quote a violating passage from the "
                "answer, the mark is PASS.\n"
                "- Then output 'Q: <0-10>' rating base quality "
                "(completeness, specificity, format) of the answer "
                "against the task expectations. 10 is rare.\n"
                "- Output nothing else."
            ),
        },
        {
            "role": "user",
            "content": (
                f"Task expectations:\n{rubric}\n\n"
                f"Requirements from human review:\n{req_lines}\n\n"
                f"Answer to grade:\n{clip(text, JUDGED_CHARS)}"
            ),
        },
    ]


def answer_first_judge_messages(
    request: object, rubric: str, reference: str, text: str
) -> Messages:
    """Grade an answer 0-10, against the judge's committed reference when it has one.

    ANSWER-FIRST: the judge already committed to its own reference answer for
    this objective (before it had seen any candidate), and grades against THAT.
    Without it the judge is reference-free and the optimizer can climb its
    preferences instead of answer quality.
    """
    answer_first_rules = (
        (
            "\nBefore seeing this answer you committed to your OWN "
            "reference answer and a MUST INCLUDE list for this "
            "objective; both are given below.\n"
            "- Grade the candidate against THAT reference and that "
            "list. Do NOT revise the reference to fit the candidate.\n"
            "- Credit only content the reference or the MUST INCLUDE "
            "list actually calls for; a fluent answer that misses "
            "them is not a good answer.\n"
        )
        if reference
        else ""
    )
    return [
        {
            "role": "system",
            "content": (
                "You are a HARSH grader of an AI crew's final deliverable. "
                "Score 0-10 against the per-task expectations:\n"
                "- completeness: every expectation addressed, none skipped\n"
                "- specificity: concrete facts/sources/structure, no filler\n"
                "- fidelity: matches the requested format and scope exactly\n"
                "10 = flawless and exceptional (rare). 7 = solid with minor "
                "gaps. 5 = acceptable but generic. 3 = major omissions. "
                "0 = failed.\n"
                f"{answer_first_rules}"
                "First, in one or two sentences, name the SPECIFIC "
                "failures, quoting the exact expectation that was "
                "violated. Then write the final grade alone on the "
                "LAST line as a bare number."
            ),
        },
        {
            "role": "user",
            "content": (
                f"Objective: {request}\n"
                f"Expectations:\n{rubric}\n"
                + (
                    "\nYour committed reference answer and required "
                    f"content:\n{clip(reference, JUDGED_CHARS)}\n"
                    if reference
                    else ""
                )
                + f"\nFinal output:\n{clip(text, JUDGED_CHARS)}"
            ),
        },
    ]


def sample_messages(judge_messages: Messages, sample_count: int) -> Messages:
    """The messages for one judge sample.

    Distinct requests: litellm's process-global cache replays a byte-identical
    prompt, which would make samples 2..N copies of sample 1 (the same trap the
    reflection bridge already works around). Unchanged when ``sample_count`` is
    1, so that path stays byte-identical to single-draw behavior.
    """
    if sample_count <= 1:
        return judge_messages
    return [
        {
            "role": "system",
            "content": f"grading pass {uuid.uuid4().hex}",
        }
    ] + judge_messages


#: gepa's default template says "write a new instruction ... within ``` blocks"
#: — an open invitation to restructure: the reflection model returned
#: {"instruction": "..."} JSON blobs that lost the [AGENT]/[TASK] document
#: structure and free-rejected every proposal (observed live, 11/11 malformed).
#: Pin the output contract to the crew-doc format instead.
CREW_REFLECTION_PROMPT_TEMPLATE = (
    "I provided an assistant with the following "
    "DOCUMENT of prompt fields that configures an AI "
    "crew (agents and tasks):\n"
    "```\n<curr_param>\n```\n\n"
    "The following are examples of task inputs, the "
    "crew's final answer, and feedback (score and "
    "judge rationale) on how the answer could be "
    "better:\n"
    "```\n<side_info>\n```\n\n"
    "Your task is to write an IMPROVED VERSION of the "
    "document above so that a future answer satisfies "
    "the feedback and every hard requirement stated "
    "in the task input.\n\n"
    "STRICT FORMAT RULES:\n"
    "- Keep EXACTLY the same structure: the same "
    "[AGENT <id>] and [TASK <id>] section headers "
    "with the same ids, and the same field labels "
    "(ROLE:, GOAL:, BACKSTORY:, DESCRIPTION:, "
    "EXPECTED_OUTPUT:).\n"
    "- Each field label starts its line, followed by "
    "the improved text for that field on the same "
    "line.\n"
    "- Do NOT output JSON, commentary, or anything "
    "except the document.\n"
    "- Output ONLY the improved document, nothing "
    "before or after it. Start your reply directly "
    "with the first [AGENT line."
)


def crew_gepa_kwargs() -> Dict[str, object]:
    """The ``gepa_kwargs`` a crew optimization passes to ``GepaPromptOptimizer``."""
    return {
        # Default minibatch of 3 sampled our SINGLE training
        # example three times per step — every candidate cost
        # 3 crew executions racing the cache (two finished the
        # same second, observed live).
        "reflection_minibatch_size": 1,
        # Strict improvement rejected TIES: a candidate that
        # fully incorporated the human requirements scored
        # 0.9 vs 0.9 on the minibatch and was discarded
        # (proposals.json, observed live). Lateral moves must
        # survive so the search can leave a flat region.
        "acceptance_criterion": "improvement_or_equal",
        # gepa-side (candidate, example) result cache: skips
        # the metric call entirely on repeats, preserving the
        # metric budget for NEW candidates.
        "cache_evaluation": True,
        "reflection_prompt_template": CREW_REFLECTION_PROMPT_TEMPLATE,
    }
