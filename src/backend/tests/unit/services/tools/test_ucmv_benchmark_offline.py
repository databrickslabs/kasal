"""The benchmark models run through the metric view generator, offline.

No workspace, no Power BI, no credential and no LLM: the model definitions in
``tests/benchmark/models`` are the generator's JSON input, and the translation
is the deterministic path only. What comes out is a benchmark record with real
translation numbers and no comparison number.
"""

from __future__ import annotations

import json
from collections import Counter

import pytest
import yaml

from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool
from tests.benchmark import offline

# `tests.benchmark.offline` puts the pip package on the path.
from kasal.sdk.benchmark import (  # isort: skip
    compare_runs,
    load_run,
    write_record,
    write_summary,
)

MODELS = offline.model_names()
#: What every model's README has to say.
_REQUIRED_README_PARTS = ("## Origin and license", "## Expected inventory", "License")


def _without_schema_urls(value):
    """The JSON value with every ``$schema`` key dropped (at any depth)."""
    if isinstance(value, dict):
        return {k: _without_schema_urls(v) for k, v in value.items() if k != "$schema"}
    if isinstance(value, list):
        return [_without_schema_urls(v) for v in value]
    return value


def _scannable_text(path, folder):
    """The text the no-address rule reads.

    The one exception is the report folder (PBIR, in Power BI's public format): each
    of its JSON files names its schema by a public Microsoft URL in ``$schema``, the
    key the format requires. Those keys are dropped before the scan; no other URL is
    allowed in the folder.
    """
    text = path.read_text("utf-8")
    if path.relative_to(folder).parts[0] != "report":
        return text
    return json.dumps(_without_schema_urls(json.loads(text)))


def _dimensions_named_like_a_join(yaml_by_view):
    """``{view: [dimension]}`` of the dimensions that have the name of one of the view's
    joins. Databricks reads ``<join>.<column>`` in such a view as a field of the dimension
    and refuses it (INVALID_EXTRACT_BASE_FIELD_TYPE)."""
    out = {}
    for view, text in yaml_by_view.items():
        spec = yaml.safe_load(text) if text else None
        if not isinstance(spec, dict):
            continue
        joins = {str(j.get("name")).lower() for j in spec.get("joins") or []}
        named = [
            d["name"]
            for d in spec.get("dimensions") or []
            if d["name"].lower() in joins
        ]
        if named:
            out[view] = named
    return out


@pytest.fixture(scope="module")
def records():
    return {
        model: offline.offline_record(model, date="2026-12-07", kasal_commit="test")
        for model in MODELS
    }


def test_the_benchmark_has_the_ported_and_the_synthetic_model():
    assert {"example_sales", "synthetic_retail"} <= set(MODELS)


@pytest.mark.parametrize("model", MODELS)
class TestModelDefinition:
    def test_every_input_file_is_json_the_generator_takes(self, model):
        definition = offline.load_definition(model)
        assert set(definition) == set(
            UCMetricViewGeneratorTool().args_schema.model_fields
        ) & set(definition)
        measures = json.loads(definition["measures_json"])
        assert measures and all(
            m["original_name"] and m["dax_expression"] and m["proposed_allocation"]
            for m in measures
        )
        tables = {
            entry["table_name"] for entry in json.loads(definition["mquery_json"])
        }
        assert {m["proposed_allocation"] for m in measures} <= tables
        assert isinstance(json.loads(definition["relationships_json"]), list)
        assert isinstance(json.loads(definition["config_json"]), dict)

    def test_the_inventory_is_the_measures_by_class(self, model):
        inventory = offline.load_inventory(model)
        measures = json.loads(offline.load_definition(model)["measures_json"])
        names = [m["original_name"] for m in measures]
        assert len(names) == len(set(names)) == inventory["measure_count"]
        assert sorted(inventory["measures"]) == sorted(names)
        assert inventory["by_class"] == dict(
            sorted(Counter(inventory["measures"].values()).items())
        )

    def test_the_readme_names_origin_license_and_inventory(self, model):
        readme = (offline.MODELS_DIR / model / "README.md").read_text("utf-8")
        for part in _REQUIRED_README_PARTS:
            assert part in readme
        inventory = offline.load_inventory(model)
        for label, count in inventory["by_class"].items():
            assert f"| `{label}` | {count} |" in readme

    def test_the_model_holds_no_address_and_no_credential(self, model):
        folder = offline.MODELS_DIR / model
        for path in sorted(p for p in folder.rglob("*") if p.is_file()):
            text = _scannable_text(path, folder).lower()
            assert "http://" not in text and "https://" not in text, path.name
            assert "client_secret" not in text and "token" not in text, path.name


@pytest.mark.parametrize("model", MODELS)
class TestOfflineRun:
    def test_the_generator_runs_without_a_model_or_a_workspace(self, model):
        run = offline.generate_offline(model)
        assert run.answer["yaml"], "no metric view was generated"
        assert run.answer["zero_view_diagnosis"] is None
        assert run.answer["llm_translation_warning"] is None
        assert _dimensions_named_like_a_join(run.answer["yaml"]) == {}

    def test_nothing_is_stored_in_the_conversion_history(self, model, monkeypatch):
        calls = []
        monkeypatch.setattr(
            "src.services.tools.uc_metric_view_generator_tool."
            "save_dax_to_conversion_history",
            lambda *args, **kwargs: calls.append(kwargs),
        )
        offline.generate_offline(model)
        assert calls == []

    def test_a_record_is_built_with_real_translation_numbers(self, model, records):
        record = records[model]
        inventory = offline.load_inventory(model)
        assert record.measures_in_scope == inventory["measure_count"]
        assert record.translated + record.untranslated == record.measures_in_scope
        assert record.translated > 0
        assert sum(record.untranslated_by_reason.values()) == record.untranslated
        assert [m.name for m in record.measures] == list(inventory["measures"])
        assert all(m.measure_class for m in record.measures)
        assert all(m.reason for m in record.measures)

    def test_an_offline_record_claims_no_comparison(self, model, records):
        record = records[model]
        assert record.label == "offline, deterministic translation only, not reconciled"
        assert record.llm_endpoint is None
        assert record.compared is None
        assert record.cells_compared is None
        assert record.cells_matching is None
        assert record.measures_at_or_above_bar is None
        assert {m.verdict for m in record.measures} <= {
            "not_compared",
            "not_translated",
        }
        assert all(m.match_share is None for m in record.measures)

    def test_the_run_is_deterministic(self, model, records):
        again = offline.offline_record(model, date="2026-12-07", kasal_commit="test")
        assert again.measures == records[model].measures


def test_the_sales_view_of_sales_returns_with_the_live_options_deploys_its_joins():
    """The live run's options (README of the model): its Sales view joins Product, which
    has a column Product, and exposes the column as the dimension ``product``."""
    run = offline._generate(
        "sales_returns_sample",
        use_llm_fallback=False,
        enable_reconciliation=False,
        what_if_values='{"% Return Rate": 25}',
        static_ranks=True,
    )
    sales = yaml.safe_load(run.answer["yaml"]["Sales"])
    assert "product" in {d["name"] for d in sales["dimensions"]}
    assert _dimensions_named_like_a_join(run.answer["yaml"]) == {}


def test_the_record_does_not_take_the_generators_own_totals(records):
    """The generator's `stats` count column sums and miss unallocated measures."""
    run = offline.generate_offline("example_sales")
    by_table = sum(table.get("translated", 0) for table in run.answer["stats"].values())
    assert by_table != records["example_sales"].translated


def test_result_files_are_written_for_every_model(tmp_path, records):
    for record in records.values():
        folder = write_record(tmp_path, record).parent
    summary = write_summary(folder).read_text("utf-8")
    assert sorted(load_run(folder)) == MODELS
    assert "offline, deterministic translation only, not reconciled" in summary
    for model in MODELS:
        assert f"| {model} |" in summary


def test_the_latest_result_folder_is_the_newest_day_and_a_clean_commit_first(tmp_path):
    assert offline.latest_results(tmp_path) is None
    for name in ("2026-12-01_bbb", "2026-12-07_aaa-dirty", "2026-12-07_aaa", "notes"):
        (tmp_path / name).mkdir()
    (tmp_path / "2026-12-31_file").write_text("", "utf-8")
    assert offline.latest_results(tmp_path) == tmp_path / "2026-12-07_aaa"


def test_a_result_translated_by_a_model_is_never_the_latest_offline_result(tmp_path):
    """Like with like: the offline gate compares with a deterministic result."""

    def result(folder: str, **fields):
        (tmp_path / folder).mkdir()
        record = {"run_kind": "offline", "llm_endpoint": None, **fields}
        (tmp_path / folder / "m.json").write_text(json.dumps(record), "utf-8")

    result("2026-12-01_aaa")
    result("2026-12-08_bbb", llm_endpoint="an-endpoint")
    result("2026-12-09_ccc", run_kind="live")
    assert offline.latest_results(tmp_path) == tmp_path / "2026-12-01_aaa"
    assert not offline.is_deterministic(tmp_path / "2026-12-08_bbb")


def test_the_committed_llm_results_are_labelled_as_what_they_are():
    """Kept in a folder of their own, each naming its endpoint, none compared."""
    assert offline.LLM_RESULTS_DIR != offline.RESULTS_DIR
    folders = [p for p in offline.LLM_RESULTS_DIR.iterdir() if p.is_dir()]
    assert folders, f"no committed result in {offline.LLM_RESULTS_DIR}"
    for folder in folders:
        assert not offline.is_deterministic(folder)
        for record in load_run(folder).values():
            assert record.run_kind == "offline" and record.llm_endpoint
            assert record.label == (
                f"offline model definition, LLM translation on "
                f"({record.llm_endpoint}), not deployed, not reconciled"
            )
            assert record.compared is None and record.share_at_bar is None


def test_the_translator_is_not_worse_than_the_last_committed_result(records):
    """The regression gate, offline: fails when a change loses a translation.

    When a change is meant to lose one, or gains one, write new results with
    `python -m tests.benchmark.offline` and commit them with the change.
    """
    previous = offline.latest_results()
    assert previous is not None, f"no committed result in {offline.RESULTS_DIR}"
    assert offline.is_deterministic(previous)
    assert all(r.llm_endpoint is None for r in load_run(previous).values())
    result = compare_runs(records, load_run(previous))
    assert result.passed, "\n".join(r.message for r in result.regressions)
