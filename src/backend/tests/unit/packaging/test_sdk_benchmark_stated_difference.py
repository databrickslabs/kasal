"""The stated difference of a translated measure, in the record, the builder, the gate and the report."""

from __future__ import annotations

import json

from kasal.sdk.benchmark import BenchmarkRecord, MeasureOutcome, build_record
from kasal.sdk.benchmark.gate import compare_runs, difference_changes
from kasal.sdk.benchmark.record import MATCHED, NOT_TRANSLATED
from kasal.sdk.benchmark.report import count_line, summary_markdown

VIEW = """
version: '1.1'
source: main.demo.sales
measures:
  - name: revenue
    expr: SUM(source.revenue)
  - name: top_rank
    expr: MIN(source.product_rank)
"""


def generator(*, stated=True, rank_stated="rank over all data; does not react to the query's filters"):
    row = {"measure_name": "revenue", "original_name": "Revenue", "sql_expr": "SUM(source.revenue)"}
    rank_row = {"measure_name": "top_rank", "original_name": "Top Rank", "sql_expr": "MIN(source.product_rank)"}
    if stated:
        row["stated_difference"] = ""
        rank_row["stated_difference"] = rank_stated
    return {
        "measures_with_dax": [{"original_name": "Revenue", "measure_name": "revenue"}, {"original_name": "Top Rank", "measure_name": "top_rank"}],
        "resolved_measures_by_table": {"Sales": [row, rank_row]},
        "yaml": {"Sales": VIEW},
        "untranslatable_items": [],
    }


def outcome(name, verdict=MATCHED, stated=None, known=True):
    return MeasureOutcome(name, None, verdict, None, "", stated_difference=stated, difference_known=known)


def record_of(*measures):
    return BenchmarkRecord(
        model="m", date="2026-12-09", kasal_commit=None, llm_endpoint=None, run_kind="offline",
        measures_in_scope=len(measures), translated=sum(m.verdict != NOT_TRANSLATED for m in measures),
        untranslated=sum(m.verdict == NOT_TRANSLATED for m in measures), untranslated_by_reason={},
        compared=None, cells_compared=None, cells_matching=None, measures_at_or_above_bar=None,
        run_time_seconds=None, measures=tuple(measures),
    )


def test_builder_carries_the_stated_difference_of_the_placed_measure():
    record = build_record(model="m", date="2026-12-09", generator=generator(), inventory=None)
    by_name = {m.name: m for m in record.measures}
    assert by_name["Revenue"].stated_difference is None and by_name["Revenue"].difference_known
    assert by_name["Top Rank"].stated_difference.startswith("rank over all data")
    assert record.translated_exact == 1
    assert record.translated_with_stated_difference == 1


def test_answer_without_the_field_is_unknown_not_exact():
    record = build_record(model="m", date="2026-12-09", generator=generator(stated=False))
    assert all(not m.difference_known for m in record.measures)
    assert record.translated_exact is None
    assert record.translated_with_stated_difference is None
    assert record.business_translated_exact is None
    assert "translated exact n/a, with a stated difference n/a" in count_line(record)


def test_untranslated_measures_do_not_count_either_way():
    record = record_of(outcome("a"), outcome("b", NOT_TRANSLATED, known=True))
    assert record.translated_exact == 1
    assert record.translated_with_stated_difference == 0


def test_business_totals_leave_out_non_business_classes():
    display = MeasureOutcome("d", "display", MATCHED, None, "", stated_difference="x")
    record = record_of(outcome("a"), outcome("b", stated="s"), display)
    assert record.translated_with_stated_difference == 2
    assert record.business_translated_with_stated_difference == 1
    assert record.business_translated_exact == 1


def test_round_trip_keeps_known_and_unknown():
    known = record_of(outcome("a", stated="s"))
    data = json.loads(json.dumps(known.to_dict()))
    assert data["translated_with_stated_difference"] == 1
    back = BenchmarkRecord.from_dict(data)
    assert back.measures[0].stated_difference == "s" and back.measures[0].difference_known
    # an old result: no per-measure field at all
    old = json.loads(json.dumps(known.to_dict()))
    for measure in old["measures"]:
        measure.pop("stated_difference", None)
    loaded = BenchmarkRecord.from_dict(old)
    assert loaded.translated_exact is None
    assert loaded.measures[0].difference_known is False
    assert loaded.to_dict()["measures"][0].get("stated_difference", "absent") == "absent"


def test_gate_names_an_exact_to_stated_move_as_a_note_not_a_regression():
    previous = record_of(outcome("Top Rank", MATCHED))
    new = record_of(outcome("Top Rank", MATCHED, stated="rank over all data"))
    notes = difference_changes(new, previous)
    assert len(notes) == 1 and "'Top Rank'" in notes[0] and "not a regression" in notes[0]
    result = compare_runs({"m": new}, {"m": previous})
    assert result.passed
    assert any("moved from exact to a stated difference" in n for n in result.notes)


def test_gate_is_silent_for_an_old_previous_result():
    previous = record_of(outcome("Top Rank", MATCHED, known=False))
    new = record_of(outcome("Top Rank", MATCHED, stated="rank"))
    assert difference_changes(new, previous) == []


def test_summary_table_has_the_stated_difference_columns():
    record = record_of(outcome("a"), outcome("b", stated="s"))
    text = summary_markdown({"m": record})
    assert "| Exact | Stated difference | Business exact | Business stated difference |" in text
    assert "with a stated difference 1" in count_line(record)
