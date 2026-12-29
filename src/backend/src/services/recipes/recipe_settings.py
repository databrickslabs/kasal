"""The engine settings the recipe library reads, one reader per knob.

Shared by mining and retrieval (``recipes``), the exemplar experiment
(``exemplars``) and its measurement (``trials``), so each reads the same value
through the same function.
"""

from src.services.settings.engine_settings import setting as engine_setting


# How many recent runs one sweep reads: the mining batch, and the window trial
# linking scans for the runs generated crews became.
def mine_batch() -> int:
    return int(engine_setting("workflow_recipe_mine_batch"))


# Minimum cosine similarity for a recipe to be offered for reuse.
#
# Measured on the dev corpus (51 recipes, local nomic-embed-text): genuinely
# matching prompts scored 0.818 / 0.826 / 0.831, while an unrelated prompt
# ("build me a snake game in python") topped out at 0.456. 0.75 sits in that gap
# with margin on the noise side, because the costs are asymmetric — missing a
# reusable crew just means generating it as before, whereas offering the wrong
# crew wastes the user's attention and erodes trust in every later suggestion.
#
# The absolute scale is MODEL-DEPENDENT: swapping the embedder (dev Ollama vs
# production databricks-gte-large-en) shifts these numbers, so re-measure before
# assuming this default transfers. Hence the env override.
def configured_min_similarity() -> float:
    return float(engine_setting("workflow_recipe_min_similarity"))


# Kill-switch for feeding past crews into generation as few-shot examples. The
# real gate is curation (only human-blessed recipes are ever used, so this is
# inert until a workspace curates), but a single switch to turn the whole
# behaviour off is worth having when diagnosing a generation regression.
def exemplars_enabled() -> bool:
    return bool(engine_setting("workflow_recipe_exemplars"))


# Fraction of ELIGIBLE generations (those that found a blessed, above-threshold
# match) that are deliberately denied their exemplars and recorded as controls.
#
# This is the only thing that makes the effectiveness report mean anything.
# Without it the comparison available is "generations that matched a past crew"
# vs "generations that did not" — but matching a past crew IS the definition of
# repeat work, and repeat work succeeds more often on its own merits. That
# comparison would credit the feature for the familiarity of the request and
# would look good even if the exemplar text were replaced with lorem ipsum.
#
# Default 0.0 (off): a holdout is a real cost — some fraction of users get a
# deliberately worse-informed generation — so it is opted into for a measurement
# window, not left running. 0.2 for a few hundred generations is enough to see a
# large effect; small effects need more than a single workspace can produce.
def holdout_fraction() -> float:
    return float(engine_setting("workflow_recipe_holdout"))
