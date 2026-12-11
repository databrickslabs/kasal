"""The option ``approximations`` on the benchmark models, offline (rules only, no LLM).

``off`` writes what the generator wrote before the option existed: no approximation anywhere in the
answer. ``label`` (the default) only adds: every measure ``off`` translates is in the ``label``
views with the same SQL and window, the exact and stated-difference counts are the same, and
what ``label`` adds is counted as approximated, never as exact.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool
from tests.benchmark import offline

from kasal.sdk.benchmark import build_record  # isort: skip

MODELS = offline.model_names()


def _answer(model: str, mode: str) -> dict:
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            **offline.load_definition(model),
            catalog=offline.SCRATCH_CATALOG,
            schema_name=offline.SCRATCH_SCHEMA,
            use_llm_fallback=False,
            approximations=mode,
        )
    return json.loads(raw)


#: The placeholder of the catch-all view (``none_allocated_emitter``) when nothing in it translates.
#: It is not a measure of the model: placing the measures the catch-all held removes it.
_PLACEHOLDER = "_documented_only_placeholder"


def _measures(answer: dict) -> dict[str, dict]:
    found: dict[str, dict] = {}
    for table, text in (answer.get("yaml") or {}).items():
        parsed = yaml.safe_load(text) if isinstance(text, str) else None
        for measure in (parsed or {}).get("measures") or []:
            if measure["name"] != _PLACEHOLDER:
                found[f"{table}.{measure['name']}"] = measure
    return found


@pytest.fixture(scope="module")
def answers():
    return {model: (_answer(model, "off"), _answer(model, "label")) for model in MODELS}


def _record(model: str, answer: dict):
    return build_record(
        model=model, date="2026-12-10", generator=answer,
        inventory=offline.load_inventory(model),
    )


@pytest.mark.parametrize("model", MODELS)
def test_off_writes_no_approximation(model, answers):
    off, _ = answers[model]
    assert "approximations" not in (off.get("limitations") or {})
    assert '"approximation"' not in json.dumps(off.get("resolved_measures_by_table"))
    assert "APPROXIMATION" not in json.dumps(off.get("yaml"))
    assert _record(model, off).translated_approximated == 0


@pytest.mark.parametrize("model", MODELS)
def test_label_only_adds_and_counts_what_it_adds_apart(model, answers):
    off, label = answers[model]
    before, after = _measures(off), _measures(label)
    for name, measure in before.items():
        assert name in after, f"{name} was lost"
        for key in ("expr", "window"):
            assert after[name].get(key) == measure.get(key), name
        assert "APPROXIMATION" not in str(after[name].get("comment")), name
    added = set(after) - set(before)
    assert all("APPROXIMATION: " in str(after[n].get("comment")) for n in added)
    old, new = _record(model, off), _record(model, label)
    assert new.translated_exact == old.translated_exact
    assert new.translated_with_stated_difference == old.translated_with_stated_difference
    assert new.translated == old.translated + new.translated_approximated
    listed = (label.get("limitations") or {}).get("approximations") or {}
    assert listed.get("count") == new.translated_approximated
