"""Every model an example crew names must be a model the seeds create.

The example crews under `src/docs/examples/` are imported as they are, by the UI
and by `kasal init`. An agent whose `llm` is not in the seeded catalogue does not
fail with "unknown model": the run falls back to another provider and stops on
that provider's missing API key, which says nothing about the real cause.
"""

import json
from pathlib import Path

import pytest

from src.seeds.model_configs import DEFAULT_MODELS

EXAMPLES = Path(__file__).resolve().parents[5] / "src" / "docs" / "examples"
DEFINITIONS = sorted(EXAMPLES.glob("crew_*.json")) + sorted(
    EXAMPLES.glob("flow_*.json")
)
_MODEL_KEYS = (
    "llm",
    "function_calling_llm",
    "manager_llm",
    "planning_llm",
    "reasoning_llm",
)


def _models(value: object) -> list[str]:
    found: list[str] = []
    if isinstance(value, dict):
        for key, item in value.items():
            if key in _MODEL_KEYS and isinstance(item, str) and item:
                found.append(item)
            else:
                found.extend(_models(item))
    elif isinstance(value, list):
        for item in value:
            found.extend(_models(item))
    return found


def test_there_are_examples_to_check():
    assert DEFINITIONS


@pytest.mark.parametrize("path", DEFINITIONS, ids=lambda p: p.name)
def test_every_model_in_an_example_is_seeded(path):
    named = _models(json.loads(path.read_text(encoding="utf-8")))

    unknown = sorted(set(named) - set(DEFAULT_MODELS))

    assert not unknown, f"{path.name} names models the seeds do not create: {unknown}"


def test_the_example_crews_name_a_model():
    crews = sorted(EXAMPLES.glob("crew_*.json"))

    assert all(_models(json.loads(p.read_text(encoding="utf-8"))) for p in crews)
