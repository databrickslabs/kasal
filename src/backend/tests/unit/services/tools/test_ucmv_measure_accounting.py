"""The accounting of every benchmark model: each measure given is in a view or has a reason.

translated + untranslated (each with the generator's reason) = the measures of the model. A
measure the generator drops on the way (on a table with no view, under another measure's name,
after translating it) shows up here as one with no reason, or as a count that does not add up.
"""

from __future__ import annotations

import json

import pytest

from tests.benchmark import offline

MODELS = offline.model_names()
_NO_REASON = "in no generated view"


@pytest.fixture(scope="module")
def records():
    return {
        model: offline.offline_record(model, date="2026-12-10", kasal_commit="test")
        for model in MODELS
    }


@pytest.mark.parametrize("model", MODELS)
def test_the_measures_in_scope_are_the_measures_of_the_model(records, model):
    given = json.loads(offline.load_definition(model)["measures_json"])
    names = {m["original_name"] for m in given}
    record = records[model]
    assert record.measures_in_scope == len(names)
    assert {m.name for m in record.measures} == names


@pytest.mark.parametrize("model", MODELS)
def test_every_measure_is_translated_or_has_a_reason(records, model):
    record = records[model]
    assert record.translated + record.untranslated == record.measures_in_scope
    assert sum(record.untranslated_by_reason.values()) == record.untranslated
    silent = [
        m.name
        for m in record.measures
        if m.verdict == "not_translated" and (not m.reason or _NO_REASON in m.reason)
    ]
    assert silent == []
