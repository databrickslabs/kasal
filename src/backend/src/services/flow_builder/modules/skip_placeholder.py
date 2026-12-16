"""The stand-in a resumed flow returns for a crew it skipped with nothing stored.

A crew before the resume point is replayed from its checkpoint. When there is
no stored output (and no upstream output to pass through), the skip method
returns this placeholder so the flow can continue. It is not an answer: a flow
whose FINAL result is the placeholder did not produce what it was run for —
the work it should have done was skipped. That once reported COMPLETED with
"Crew '…' was skipped during checkpoint resume" as the answer
(``flow_ucmv_plus_validation`` after its second gate), so the flow body reads
its final result through :func:`skipped_crew_of` and fails such a run.
"""

import ast
import logging
from typing import Dict, Optional

logger = logging.getLogger(__name__)

#: The ``status`` value that marks a placeholder.
SKIPPED_STATUS = "skipped"

_MARKER = "was skipped during checkpoint resume"


def skip_placeholder(crew_name: str) -> Dict[str, object]:
    """The placeholder output for ``crew_name``."""
    return {
        "status": SKIPPED_STATUS,
        "crew_name": crew_name,
        "message": f"Crew '{crew_name}' {_MARKER}",
    }


def skipped_crew_of(result: object) -> Optional[str]:
    """The skipped crew's name when ``result`` IS the placeholder, else None.

    Accepts the dict and its ``str()`` (what a result looks like after it has
    been rendered as text). Anything else — a real answer that merely mentions
    the phrase — is not a placeholder.
    """
    if isinstance(result, str):
        text = result.strip()
        if not (text.startswith("{") and _MARKER in text and len(text) < 2000):
            return None
        try:
            result = ast.literal_eval(text)
        except (ValueError, SyntaxError):
            return None
    if not isinstance(result, dict):
        return None
    if result.get("status") != SKIPPED_STATUS or set(result) != {
        "status",
        "crew_name",
        "message",
    }:
        return None
    if _MARKER not in str(result.get("message", "")):
        return None
    return str(result.get("crew_name") or "")


def skipped_result_error(crew_name: str) -> str:
    """The error a run ending on the placeholder is failed with."""
    return (
        f"Flow did not finish: its final result is the checkpoint-resume "
        f"placeholder of crew '{crew_name}' — that crew was skipped with no "
        f"stored output, so no crew produced the flow's answer. Re-run the "
        f"flow from the start (or from a checkpoint that holds that crew's "
        f"output)."
    )


def fail_on_skip_placeholder(outcome: Dict[str, object]) -> Dict[str, object]:
    """``outcome`` failed when its ``result`` is the placeholder, else as it is."""
    skipped_crew = skipped_crew_of(outcome.get("result"))
    if skipped_crew is None:
        return outcome
    logger.error("Flow ended on the skip placeholder of crew '%s'", skipped_crew)
    return {
        **outcome,
        "success": False,
        "error": skipped_result_error(skipped_crew),
    }
