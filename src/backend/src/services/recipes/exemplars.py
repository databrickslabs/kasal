"""The exemplar experiment: what the recipe library feeds into one generation.

Split out of ``recipes`` so the service keeps retrieval and curation, and the
rules of the experiment live in one place: the decision record a generation
returns, and the step that turns retrieved recipes into that decision
(blessed-only, thresholded, with a random control arm). Retrieval itself, and
its failure handling, stay on ``WorkflowRecipeService.prepare_exemplars``; the
settings that switch it on and size the holdout are in ``recipe_settings``.
"""

import logging
import random
from dataclasses import dataclass, field
from typing import List, Optional, Sequence, Tuple, TypedDict

from src.models.workflow_recipe import WorkflowRecipe
from src.models.workflow_recipe_trial import ARM_CONTROL, ARM_EXEMPLAR, ARM_NONE
from src.services.recipes.distil import _roles, _task_names
from src.services.recipes.recipe_settings import (
    configured_min_similarity,
    holdout_fraction,
)

logger = logging.getLogger(__name__)


class ExemplarCandidate(TypedDict):
    """One recipe retrieval considered, recorded whether or not it was used."""

    recipe_id: int
    similarity: float
    curation: Optional[str]


@dataclass
class ExemplarDecision:
    """What the recipe library contributed to ONE crew generation.

    Returned instead of a bare string because the string is the only part
    generation needs, and everything else is the part measurement needs — the
    candidates considered, the arm assigned, and (later) the ids of what was
    produced. Bundling them keeps the caller from having to re-run retrieval to
    find out what it was given.
    """

    text: str = ""
    arm: str = ARM_NONE
    candidates: List[ExemplarCandidate] = field(default_factory=list)
    injected_recipe_ids: List[int] = field(default_factory=list)
    # First line of each injected recipe's intent, for telling the user AFTER
    # the fact that this build drew on crews they approved. Deliberately a
    # notification, not a prompt: an approval step on every generation would
    # tax the common case to confirm something the user already said yes to
    # when they marked the recipe good.
    injected_labels: List[str] = field(default_factory=list)
    prompt: str = ""

    @property
    def blessed_count(self) -> int:
        return sum(1 for c in self.candidates if c.get("curation") == "good")

    @property
    def best_similarity(self) -> Optional[float]:
        scores: List[float] = [
            c["similarity"] for c in self.candidates if c.get("similarity")
        ]
        return max(scores) if scores else None


def decide_exemplars(
    decision: ExemplarDecision,
    hits: Sequence[Tuple[WorkflowRecipe, float]],
    limit: int,
) -> ExemplarDecision:
    """Fill ``decision`` in from what retrieval found, best match first.

    Records every candidate, then injects up to ``limit`` blessed,
    above-threshold recipes — or withholds them when the holdout picks this
    generation as a control.
    """
    # Every candidate considered, not just the ones used: a report showing
    # "no exemplars ever injected" is unreadable without knowing whether
    # retrieval found nothing or found things nobody had curated.
    decision.candidates = [
        {
            "recipe_id": r.id,
            "similarity": round(float(s), 4),
            "curation": getattr(r, "curation", None),
        }
        for r, s in hits
    ]

    blessed = [
        (r, s)
        for r, s in hits
        if getattr(r, "curation", None) == "good" and s >= configured_min_similarity()
    ][:limit]
    if not blessed:
        return decision  # arm stays ARM_NONE

    if _assign_to_holdout():
        decision.arm = ARM_CONTROL
        logger.info(
            "[WorkflowRecipes] Holdout: withholding %s exemplar(s) "
            "from this generation (control arm)",
            len(blessed),
        )
        return decision

    decision.arm = ARM_EXEMPLAR
    decision.injected_recipe_ids = [r.id for r, _ in blessed]
    decision.injected_labels = [
        (r.intent_text or "").splitlines()[0][:120] for r, _ in blessed
    ]
    decision.text = _format_exemplars(blessed)
    return decision


def _assign_to_holdout() -> bool:
    """Randomly, per generation, at ``holdout_fraction()``.

    Per generation rather than per prompt: assigning by prompt hash would be
    stable, but a workspace repeats a handful of intents, so a hash split
    would put whole intents permanently in one arm and compare different
    WORK rather than different treatment.
    """
    fraction = holdout_fraction()
    return fraction > 0.0 and random.SystemRandom().random() < fraction


def _format_exemplars(blessed: Sequence[Tuple[WorkflowRecipe, float]]) -> str:
    """The few-shot block itself — shape and tools, never the full graph."""
    blocks = []
    for recipe, score in blessed:
        blocks.append(
            f"--- Previously built for: {recipe.intent_text.splitlines()[0]}\n"
            f"Agents ({len(recipe.agents_yaml or {})}): "
            f"{', '.join(_roles(recipe.agents_yaml))}\n"
            f"Tasks ({len(recipe.tasks_yaml or {})}): "
            f"{', '.join(_task_names(recipe.tasks_yaml))}\n"
            f"Tools actually used: {', '.join(recipe.tool_names or []) or 'none'}\n"
            f"MCP servers: {', '.join(recipe.mcp_servers or []) or 'none'}"
        )
        logger.info(
            "[WorkflowRecipes] Exemplar recipe=%s similarity=%.3f", recipe.id, score
        )

    return (
        "\n\nPREVIOUSLY SUCCESSFUL CREWS IN THIS WORKSPACE\n"
        "These were built for similar requests and a human marked them good. "
        "Treat them as evidence of what works here — the shape of the team, "
        "which tools mattered — not as a template to copy. The current "
        "request takes precedence wherever they differ.\n\n" + "\n\n".join(blocks)
    )
