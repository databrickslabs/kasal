"""The benchmark record and how it is built from the tools' answers."""

from __future__ import annotations

import pytest

from kasal.sdk.benchmark import (
    BenchmarkRecord,
    BuildError,
    MeasureOutcome,
    RecordError,
    build_record,
)
from kasal.sdk.benchmark.record import NON_BUSINESS_CLASSES, UNCLASSIFIED

SALES_VIEW = """
version: '1.1'
source: main.demo.sales
measures:
  - name: revenue
    expr: SUM(source.revenue)
  - name: orders
    expr: COUNT(*)
  - name: avg_order
    expr: MEASURE(revenue) / NULLIF(MEASURE(orders), 0)
  - name: revenue_py
    expr: MEASURE(revenue)
"""


def generator_answer() -> dict:
    """A generator answer: three measures in a view, two in none."""
    return {
        "yaml": {"Sales": SALES_VIEW, "none_allocated_measures": "measures: []"},
        "sql": {"Sales": "CREATE VIEW ..."},
        "specs_summary": {"Sales": {"view_name": "mv_sales"}},
        "measures_with_dax": [
            {"measure_name": "revenue", "original_name": "Revenue"},
            {"measure_name": "orders", "original_name": "Orders"},
            {"measure_name": "avg_order", "original_name": "Avg Order"},
            {"measure_name": "revenue_ytd", "original_name": "Revenue YTD"},
            {"measure_name": "vs_target", "original_name": "Vs Target"},
        ],
        "resolved_measures_by_table": {
            "Sales": [
                # merged with the column sum: found by the view's measure name
                {"measure_name": "revenue", "original_name": "revenue"},
                {"measure_name": "orders", "original_name": "Orders"},
                {"measure_name": "avg_order", "original_name": "Avg Order"},
                {
                    "measure_name": "revenue_py",
                    "original_name": "Revenue",
                    "helper_of": "Revenue YoY",
                },
            ]
        },
        "untranslatable_items": [
            {
                "original_name": "Revenue YTD",
                "skip_reason": "not written   to the view",
                "category": "measure_arithmetic",
            }
        ],
        "limitations": {
            "measure_allocation": {
                "cross_fact": [{"measure": "Vs Target", "facts": ["Sales", "Targets"]}]
            }
        },
        # The generator's own totals disagree with the per-measure truth.
        "stats": {"Sales": {"translated": 9, "untranslatable": 0}},
    }


def reconciliation_answer() -> dict:
    return {
        "views": {
            "main.demo.mv_sales": {
                "measures": {
                    "revenue": {
                        "pct_aligned": 100.0,
                        "cells_total": 40,
                        "cells_aligned": 40,
                        "classification": "aligned",
                    },
                    "orders": {
                        "pct_aligned": 75.0,
                        "cells_total": 40,
                        "cells_aligned": 30,
                        "classification": "trailing-edge periods differ",
                    },
                },
                "timed_out_measures": ["avg_order"],
            }
        },
        "overall": {"cells_total": 80, "cells_aligned": 70},
    }


def build(**answers) -> BenchmarkRecord:
    return build_record(
        model="demo", date="2026-12-07", generator=generator_answer(), **answers
    )


def verdicts(record: BenchmarkRecord) -> dict[str, str]:
    return {measure.name: measure.verdict for measure in record.measures}


class TestOfflineRecord:
    def test_counts_come_from_the_measures_not_from_the_generators_totals(self):
        record = build()
        assert (record.measures_in_scope, record.translated, record.untranslated) == (
            5,
            3,
            2,
        )

    def test_nothing_that_was_not_compared_has_a_number(self):
        record = build()
        assert record.run_kind == "offline"
        assert record.label == "offline, deterministic translation only, not reconciled"
        assert record.compared is None
        assert record.cells_compared is None
        assert record.cells_matching is None
        assert record.measures_at_or_above_bar is None
        assert record.share_at_bar is None
        assert record.run_time_seconds is None
        assert record.llm_endpoint is None
        assert record.kasal_commit is None

    def test_a_translated_measure_is_not_compared_and_has_no_share(self):
        record = build()
        assert verdicts(record)["Orders"] == "not_compared"
        assert all(measure.match_share is None for measure in record.measures)

    def test_a_measure_merged_with_a_column_sum_counts_as_translated(self):
        assert verdicts(build())["Revenue"] == "not_compared"

    def test_a_helper_measure_is_not_a_power_bi_measure(self):
        answer = generator_answer()
        answer["resolved_measures_by_table"]["Sales"] = [
            {"measure_name": "revenue_py", "original_name": "Revenue", "helper_of": "x"}
        ]
        record = build_record(model="demo", date="2026-12-07", generator=answer)
        assert verdicts(record)["Revenue"] == "not_translated"

    def test_a_measure_missing_from_the_written_view_is_not_translated(self):
        answer = generator_answer()
        answer["yaml"]["Sales"] = SALES_VIEW.replace("name: orders", "name: other")
        record = build_record(model="demo", date="2026-12-07", generator=answer)
        assert verdicts(record)["Orders"] == "not_translated"

    def test_a_view_that_cannot_be_read_holds_no_measure(self):
        answer = generator_answer()
        answer["yaml"]["Sales"] = "measures: [unclosed"
        record = build_record(model="demo", date="2026-12-07", generator=answer)
        assert record.translated == 0

    def test_reasons_are_the_tools_own_and_counted(self):
        record = build()
        reasons = {m.name: m.reason for m in record.measures if m.reason}
        assert reasons["Revenue YTD"] == "not written to the view"
        assert reasons["Vs Target"] == (
            "cross-fact: its columns span the tables Sales, Targets"
        )
        assert record.untranslated_by_reason == {
            "cross-fact: its columns span the tables Sales, Targets": 1,
            "not written to the view": 1,
        }

    def test_a_measure_with_no_reason_anywhere_says_so(self):
        answer = generator_answer()
        answer["untranslatable_items"] = []
        record = build_record(model="demo", date="2026-12-07", generator=answer)
        reason = next(m.reason for m in record.measures if m.name == "Revenue YTD")
        assert "gives no reason" in reason

    def test_broken_and_ambiguous_allocations_are_reasons(self):
        answer = generator_answer()
        answer["untranslatable_items"] = []
        answer["limitations"]["measure_allocation"] = {
            "broken": [{"measure": "Revenue YTD", "unknown_columns": ["netvalue"]}],
            "ambiguous": [{"measure": "Vs Target"}],
        }
        record = build_record(model="demo", date="2026-12-07", generator=answer)
        reasons = {m.name: m.reason for m in record.measures}
        assert reasons["Revenue YTD"].endswith("no table of the input: netvalue")
        assert reasons["Vs Target"].startswith("ambiguous")

    def test_class_is_the_inventorys_then_the_generators(self):
        record = build(inventory={"measures": {"Revenue": "aggregate"}})
        classes = {m.name: m.measure_class for m in record.measures}
        assert classes["Revenue"] == "aggregate"
        assert classes["Revenue YTD"] == "measure_arithmetic"
        assert classes["Orders"] is None

    def test_an_answer_without_measures_is_refused(self):
        with pytest.raises(BuildError, match="measures_with_dax"):
            build_record(model="demo", date="2026-12-07", generator={"yaml": {}})


class TestLiveRecord:
    def test_compared_measures_get_their_share_and_verdict(self):
        record = build(reconciliation=reconciliation_answer())
        by_name = {measure.name: measure for measure in record.measures}
        assert record.run_kind == "live"
        assert (by_name["Revenue"].verdict, by_name["Revenue"].match_share) == (
            "matched",
            100.0,
        )
        assert (by_name["Orders"].verdict, by_name["Orders"].match_share) == (
            "below_bar",
            75.0,
        )
        assert by_name["Orders"].reason == "trailing-edge periods differ"

    def test_the_numbers_are_sums_over_the_measures_in_scope(self):
        record = build(reconciliation=reconciliation_answer())
        assert record.compared == 2
        assert record.cells_compared == 80
        assert record.cells_matching == 70
        assert record.measures_at_or_above_bar == 1
        assert record.share_at_bar == 20.0  # 1 of the 5 measures in scope

    def test_a_timed_out_measure_is_not_compared(self):
        record = build(reconciliation=reconciliation_answer())
        measure = next(m for m in record.measures if m.name == "Avg Order")
        assert measure.verdict == "not_compared"
        assert measure.reason == "the Power BI query timed out"

    def test_a_view_whose_comparison_failed_names_the_error(self):
        record = build(
            reconciliation={"views": {"Sales": {"error": "no period"}}, "overall": {}}
        )
        measure = next(m for m in record.measures if m.name == "Orders")
        assert measure.verdict == "not_compared"
        assert measure.reason == "the comparison of its view failed: no period"
        assert (record.compared, record.cells_compared) == (0, 0)

    def test_the_share_is_computed_from_the_cells_when_it_is_not_given(self):
        answer = reconciliation_answer()
        del answer["views"]["main.demo.mv_sales"]["measures"]["orders"]["pct_aligned"]
        record = build(reconciliation=answer)
        assert next(m for m in record.measures if m.name == "Orders").match_share == 75

    def test_the_bar_decides_the_verdict(self):
        record = build(reconciliation=reconciliation_answer(), bar_pct=70.0)
        assert verdicts(record)["Orders"] == "matched"
        assert record.measures_at_or_above_bar == 2

    def test_a_view_that_did_not_deploy(self):
        record = build(
            deploy={
                "deployment_results": {
                    "Sales": {"status": "error", "message": "denied"}
                }
            },
            reconciliation=reconciliation_answer(),
        )
        assert set(verdicts(record).values()) == {"not_deployed", "not_translated"}
        assert record.measures[0].reason == "its view did not deploy: denied"
        assert record.compared == 0

    def test_a_measure_the_check_could_not_run(self):
        record = build(
            check={
                "mode": "check",
                "results": {
                    "Sales": {
                        "per_measure": {
                            "orders": {"status": "fail", "error": "UNRESOLVED_COLUMN"},
                            "revenue": {"status": "ok"},
                        }
                    }
                },
            },
            reconciliation=reconciliation_answer(),
        )
        by_name = {measure.name: measure for measure in record.measures}
        assert by_name["Orders"].verdict == "check_failed"
        assert "UNRESOLVED_COLUMN" in by_name["Orders"].reason
        assert by_name["Revenue"].verdict == "matched"

    def test_a_generator_that_compared_its_views_itself(self):
        """Its answer holds the comparison and what its own deploy did."""
        answer = generator_answer()
        answer["yaml"]["Sales"] = SALES_VIEW.replace("- name: orders", "- name: gone")
        answer["reconciliation"] = reconciliation_answer()
        answer["cycles"] = [
            {"deploy_healed": {"Sales": ["measure avg_order removed: first cycle"]}},
            {"deploy_healed": {"Sales": ["measure orders removed: UNRESOLVED_COLUMN"]}},
        ]
        record = build_record(
            model="demo",
            date="2026-12-07",
            generator=answer,
            reconciliation=answer["reconciliation"],
        )
        by_name = {measure.name: measure for measure in record.measures}
        assert by_name["Orders"].verdict == "not_deployed"
        assert by_name["Orders"].reason == (
            "removed so that its view could deploy: "
            "measure orders removed: UNRESOLVED_COLUMN"
        )
        assert by_name["Revenue"].verdict == "matched"
        assert (record.translated, record.untranslated) == (3, 2)

    def test_a_view_the_generators_own_deploy_could_not_create(self):
        answer = generator_answer()
        answer["cycles"] = [{"deploy_failures": {"Sales": "error: PERMISSION_DENIED"}}]
        record = build_record(
            model="demo",
            date="2026-12-07",
            generator=answer,
            reconciliation={"views": {}, "overall": {}},
        )
        measure = next(m for m in record.measures if m.name == "Revenue")
        assert measure.verdict == "not_deployed"
        assert measure.reason == "its view did not deploy: error: PERMISSION_DENIED"

    def test_a_measure_in_two_views_takes_the_failing_one(self):
        answer = generator_answer()
        answer["yaml"]["Other"] = SALES_VIEW
        answer["resolved_measures_by_table"]["Other"] = [
            {"measure_name": "orders", "original_name": "Orders"}
        ]
        recon = reconciliation_answer()
        recon["views"]["Other"] = {
            "measures": {
                "orders": {"pct_aligned": 100.0, "cells_total": 4, "cells_aligned": 4}
            }
        }
        record = build_record(
            model="demo", date="2026-12-07", generator=answer, reconciliation=recon
        )
        assert verdicts(record)["Orders"] == "below_bar"


class TestRecordOnDisk:
    def test_round_trip(self):
        record = build(
            reconciliation=reconciliation_answer(),
            kasal_commit="abc123",
            llm_endpoint="databricks-claude-sonnet-4-5",
            run_time_seconds=12.5,
        )
        assert BenchmarkRecord.from_dict(record.to_dict()) == record

    def test_the_file_holds_exactly_the_planned_fields(self):
        data = build().to_dict()
        assert set(data) == {
            "schema_version",
            "model",
            "date",
            "kasal_commit",
            "llm_endpoint",
            "run_kind",
            "label",
            "bar_pct",
            "business_measures_in_scope",
            "business_translated",
            "business_share_translated",
            "business_measures_at_or_above_bar",
            "business_share_at_bar",
            "business_translated_exact",
            "business_translated_with_stated_difference",
            "business_translated_approximated",
            "measures_in_scope",
            "translated",
            "translated_exact",
            "translated_with_stated_difference",
            "translated_approximated",
            "approximated_at_or_above_bar",
            "untranslated",
            "untranslated_by_reason",
            "compared",
            "cells_compared",
            "cells_matching",
            "measures_at_or_above_bar",
            "share_at_bar",
            "by_class",
            "run_time_seconds",
            "measures",
        }
        assert set(data["measures"][0]) == {
            "name",
            "class",
            "verdict",
            "match_share",
            "reason",
        }

    @pytest.mark.parametrize(
        ("change", "message"),
        [
            ({"schema_version": 99}, "schema_version"),
            ({"run_kind": "guessed"}, "run_kind"),
            ({"measures": "none"}, "measures"),
            ({"translated": "six"}, "translated"),
            ({"translated": True}, "translated"),
        ],
    )
    def test_a_file_that_is_not_a_record_is_refused(self, change, message):
        with pytest.raises(RecordError, match=message):
            BenchmarkRecord.from_dict({**build().to_dict(), **change})

    def test_an_unknown_verdict_is_refused(self):
        with pytest.raises(RecordError, match="unknown verdict"):
            MeasureOutcome.from_dict({"name": "x", "verdict": "fine"})

    def test_something_that_is_not_an_object_is_refused(self):
        with pytest.raises(RecordError, match="JSON object"):
            BenchmarkRecord.from_dict([])  # type: ignore[arg-type]


def measure(name: str, klass: str | None, verdict: str) -> MeasureOutcome:
    share = 95.0 if verdict == "matched" else None
    return MeasureOutcome(name, klass, verdict, share, "")


def record_of(*measures: MeasureOutcome, compared: bool = False) -> BenchmarkRecord:
    """A consistent record from its measures, offline or with the comparison."""
    untranslated = sum(m.verdict == "not_translated" for m in measures)
    at_bar = sum(m.verdict == "matched" for m in measures)
    return BenchmarkRecord(
        model="demo",
        date="2026-12-08",
        kasal_commit=None,
        llm_endpoint=None,
        run_kind="live" if compared else "offline",
        measures_in_scope=len(measures),
        translated=len(measures) - untranslated,
        untranslated=untranslated,
        untranslated_by_reason={},
        compared=None,
        cells_compared=None,
        cells_matching=None,
        measures_at_or_above_bar=at_bar if compared else None,
        run_time_seconds=None,
        measures=tuple(measures),
    )


class TestBusinessFigures:
    def test_the_non_business_classes_are_display_and_selected_value(self):
        assert NON_BUSINESS_CLASSES == frozenset(
            {"display", "display_layer", "selected_value"}
        )

    def test_the_generators_display_layer_class_leaves_the_business_scope(self):
        # The customer inventories name the class display_layer; it must not count as business.
        record = BenchmarkRecord(
            model="m",
            date="2026-12-14",
            kasal_commit=None,
            llm_endpoint=None,
            run_kind="offline",
            measures_in_scope=3,
            translated=2,
            untranslated=1,
            untranslated_by_reason={},
            compared=None,
            cells_compared=None,
            cells_matching=None,
            measures_at_or_above_bar=None,
            run_time_seconds=None,
            measures=(
                measure("Revenue", "aggregate", "matched"),
                measure("Label", "display_layer", "not_translated"),
                measure("Margin", "arithmetic", "below_bar"),
            ),
        )
        assert record.measures_in_scope == 3
        assert record.business_measures_in_scope == 2
        assert record.business_translated == 2
        assert record.business_share_translated == 100.0
        assert record.by_class["display_layer"]["business"] is False

    def test_the_business_scope_leaves_out_the_non_business_classes(self):
        record = record_of(
            measure("Revenue", "aggregate", "not_compared"),
            measure("Margin %", "arithmetic", "not_translated"),
            measure("Label", "display", "not_translated"),
            measure("Slicer Value", "selected_value", "not_compared"),
        )
        assert record.measures_in_scope == 4
        assert record.business_measures_in_scope == 2
        assert record.business_translated == 1
        assert record.business_share_translated == 50.0
        assert record.translated == 2

    def test_a_measure_of_unknown_class_is_a_business_measure(self):
        record = record_of(measure("Mystery", None, "not_compared"))
        assert record.business_measures_in_scope == 1
        assert record.by_class[UNCLASSIFIED]["business"] is True

    def test_the_by_class_table_keeps_the_non_business_classes(self):
        record = record_of(
            measure("Revenue", "aggregate", "not_compared"),
            measure("Label", "display", "not_translated"),
        )
        assert list(record.by_class) == ["aggregate", "display"]
        assert record.by_class["display"] == {
            "business": False,
            "in_scope": 1,
            "translated": 0,
            "at_or_above_bar": None,
        }

    def test_offline_nothing_is_at_the_bar(self):
        record = record_of(measure("Revenue", "aggregate", "not_compared"))
        assert record.business_measures_at_or_above_bar is None
        assert record.business_share_at_bar is None

    def test_compared_only_business_measures_count_at_the_bar(self):
        record = record_of(
            measure("Revenue", "aggregate", "matched"),
            measure("Cost", "aggregate", "below_bar"),
            measure("Label", "display", "matched"),
            compared=True,
        )
        assert record.business_measures_at_or_above_bar == 1
        assert record.business_share_at_bar == 50.0
        assert record.share_at_bar == 66.7

    def test_no_business_measure_gives_no_share(self):
        record = record_of(measure("Label", "display", "not_translated"))
        assert record.business_share_translated is None

    def test_a_record_without_the_business_fields_gives_the_same_figures(self):
        record = record_of(
            measure("Revenue", "aggregate", "matched"),
            measure("Label", "display", "not_translated"),
            compared=True,
        )
        old = record.to_dict()
        for key in (
            "business_measures_in_scope",
            "business_translated",
            "business_share_translated",
            "business_measures_at_or_above_bar",
            "business_share_at_bar",
            "by_class",
        ):
            del old[key]
        loaded = BenchmarkRecord.from_dict(old)
        assert loaded.business_measures_in_scope == 1
        assert loaded.business_share_at_bar == 100.0
        assert loaded.by_class == record.by_class
