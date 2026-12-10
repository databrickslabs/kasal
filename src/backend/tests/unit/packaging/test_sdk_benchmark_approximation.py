"""An approximated measure in the record, the builder, the gate and the report: its own count, never
inside "exact" and never inside "stated difference"."""

from __future__ import annotations

import json

from kasal.sdk.benchmark import BenchmarkRecord, MeasureOutcome, build_record
from kasal.sdk.benchmark.gate import compare_runs
from kasal.sdk.benchmark.record import BELOW_BAR, MATCHED, NOT_TRANSLATED
from kasal.sdk.benchmark.report import count_line, summary_markdown
from kasal.sdk.outcomes import run_metrics

VIEW = """
version: '1.1'
source: main.demo.sales
measures:
  - name: revenue
    expr: SUM(source.revenue)
  - name: top_rank
    expr: MIN(source.product_rank)
  - name: selected_revenue
    expr: MEASURE(revenue)
"""


def generator():
    rows = [
        {"measure_name": "revenue", "original_name": "Revenue", "stated_difference": ""},
        {"measure_name": "top_rank", "original_name": "Top Rank", "stated_difference": "rank over all data"},
        {
            "measure_name": "selected_revenue",
            "original_name": "Selected Revenue",
            "stated_difference": "",
            "approximation": "ALLSELECTED(Date) read as ALL(Date)",
        },
    ]
    return {
        "measures_with_dax": [
            {"original_name": r["original_name"], "measure_name": r["measure_name"]} for r in rows
        ],
        "resolved_measures_by_table": {"Sales": rows},
        "yaml": {"Sales": VIEW},
        "untranslatable_items": [],
    }


def outcome(name, verdict=MATCHED, stated=None, approximation=None, measure_class=None):
    return MeasureOutcome(
        name, measure_class, verdict, None, "", stated_difference=stated, approximation=approximation
    )


def record_of(*measures, compared=False):
    return BenchmarkRecord(
        model="m", date="2026-12-10", kasal_commit=None, llm_endpoint=None, run_kind="offline",
        measures_in_scope=len(measures), translated=sum(m.verdict != NOT_TRANSLATED for m in measures),
        untranslated=sum(m.verdict == NOT_TRANSLATED for m in measures), untranslated_by_reason={},
        compared=None, cells_compared=None, cells_matching=None,
        measures_at_or_above_bar=sum(m.verdict == MATCHED for m in measures) if compared else None,
        run_time_seconds=None, measures=tuple(measures),
    )


def test_the_builder_reads_the_approximation_and_counts_it_apart():
    record = build_record(model="m", date="2026-12-10", generator=generator())
    by_name = {m.name: m for m in record.measures}
    assert by_name["Selected Revenue"].approximation == "ALLSELECTED(Date) read as ALL(Date)"
    assert by_name["Revenue"].approximation is None
    assert (
        record.translated_exact,
        record.translated_with_stated_difference,
        record.translated_approximated,
    ) == (1, 1, 1)
    assert record.translated == 3
    assert record.business_translated_approximated == 1


def test_an_approximation_that_also_states_a_difference_is_approximated_only():
    record = record_of(outcome("a"), outcome("b", stated="s", approximation="x"))
    assert (record.translated_exact, record.translated_with_stated_difference) == (1, 0)
    assert record.translated_approximated == 1


def test_business_and_compared_counts():
    display = outcome("d", approximation="x", measure_class="display")
    record = record_of(
        outcome("a", approximation="x"), outcome("b", BELOW_BAR, approximation="y"), display,
        compared=True,
    )
    assert record.translated_approximated == 3
    assert record.business_translated_approximated == 2
    assert record.approximated_at_or_above_bar == 2
    assert record_of(outcome("a", approximation="x")).approximated_at_or_above_bar is None


def test_the_file_round_trips_and_an_old_result_has_no_approximation():
    record = record_of(outcome("a"), outcome("b", approximation="x"))
    data = json.loads(json.dumps(record.to_dict()))
    assert data["translated_approximated"] == 1
    assert "approximation" not in data["measures"][0]
    assert data["measures"][1]["approximation"] == "x"
    assert BenchmarkRecord.from_dict(data) == record


def test_the_gate_fails_an_exact_measure_that_became_an_approximation():
    previous = record_of(outcome("a"))
    new = record_of(outcome("a", approximation="x"))
    result = compare_runs({"m": new}, {"m": previous})
    assert not result.passed
    assert [r.rule for r in result.regressions] == ["exact_became_approximated"]
    # A gap that became an approximation is a gain, not a regression.
    gained = compare_runs(
        {"m": record_of(outcome("a", approximation="x"))},
        {"m": record_of(outcome("a", NOT_TRANSLATED))},
    )
    assert gained.passed


def test_the_report_and_the_console_line_show_the_approximated_count():
    record = record_of(outcome("a"), outcome("b", approximation="x"))
    assert count_line(record).endswith("approximated 1")
    assert "| Approximated | Business approximated | Approximated at or above 90 % |" in (
        summary_markdown({"m": record})
    )


def test_the_headless_summary_reads_the_generators_count():
    answer = {"yaml": {}, "sql": {}, "limitations": {"approximations": {"count": 4}}}
    assert run_metrics(answer).measures_approximated == 4
    assert run_metrics({"yaml": {}, "sql": {}}).measures_approximated is None
