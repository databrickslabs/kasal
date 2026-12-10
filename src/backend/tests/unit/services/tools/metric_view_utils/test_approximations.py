"""Approximated measures (option ``approximations``), the rule path and the shared pieces.

Synthetic view specs: a Sales fact with a calendar join whose month dimension is derived from the
date. ``CALCULATE([M], ALLSELECTED('Calendar'[Date]))`` is refused with the option off and placed
as a labelled approximation with ``label``; a measure that reads it carries the label too.
"""

from __future__ import annotations

import pytest

from src.services.tools.metric_view_utils import approximations as ap
from src.services.tools.metric_view_utils import context_removal as cr
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml
from src.services.tools.uc_metric_view_generator_utils.pipeline_config_assembly import (
    apply_config_overlays,
)

_SELECTED = "ALLSELECTED('Calendar'[Date])"
_JOIN = {"name": "calendar", "source": "cat.sch.calendar", "on": "source.Date = calendar.Date"}
_MONTH = {"name": "Date_month", "expr": "DATE_TRUNC('month', calendar.Date)"}


def _measure(name, sql, dax="", *, removed=None, approximation="", category="single_table"):
    return TranslationResult(
        measure_name=name.lower().replace(" ", "_"),
        original_name=name,
        sql_expr=sql,
        is_translatable=sql is not None,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category=category,
        removed_context=list(removed or []),
        approximation=approximation,
    )


def _spec(measures, dimensions=(_MONTH,), key="Sales"):
    return MetricViewSpec(
        fact_table_key=key,
        source_table="cat.sch.sales",
        view_name=f"{key.lower()}_view",
        comment="",
        joins=[dict(_JOIN)],
        dimensions=[dict(d) for d in dimensions],
        measures=list(measures),
        untranslatable=[],
    )


class _Host:
    def __init__(self, approximate):
        self.approximate = approximate

    def _parse_calculate_filters(self, filter_text, table_key):
        return [] if not filter_text.strip() else None

    def _resolve_measure_ref(self, ref_name, extra_filters):
        return None


# ── the option ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "raw, mode",
    [(None, "label"), ("", "label"), ("label", "label"), ("OFF", "off"), (False, "off"), (True, "label")],
)
def test_the_option_defaults_to_label_and_reads_off(raw, mode):
    assert ap.parse_mode(raw) == mode


def test_a_wrong_value_fails_before_the_run():
    with pytest.raises(ValueError, match="approximations must be one of"):
        ap.parse_mode("sometimes")
    config: dict = {"approximations": "maybe"}
    with pytest.raises(ValueError):
        apply_config_overlays(
            config,
            in_recon_loop=False,
            naming_raw=None,
            implicit_column_measures_raw=None,
            manual_overrides_raw=None,
        )
    config = {}
    apply_config_overlays(
        config,
        in_recon_loop=False,
        naming_raw=None,
        implicit_column_measures_raw=None,
        manual_overrides_raw=None,
        approximations_raw="off",
    )
    assert config["approximations"] == "off" and not ap.enabled(config)


# ── the rule: ALLSELECTED read as ALL ─────────────────────────────────────────


def test_off_refuses_allselected_as_before():
    ref = {"ref_name": "Units Returned", "filter_text": _SELECTED}
    sql, reason = cr.translate_ref(_Host(False), ref, "Sales")
    assert sql is None and "keeps the report's selections" in reason


def test_label_reads_allselected_as_all_and_marks_the_target():
    ref = {"ref_name": "Units Returned", "filter_text": _SELECTED}
    sql, sentinel = cr.translate_ref(_Host(True), ref, "Sales")
    assert sql == "MEASURE(units_returned)"
    assert cr.parse_removed(sentinel) == [
        {"table": "Calendar", "column": "Date", ap.ALLSELECTED_KEY: True}
    ]


def test_allselected_of_every_table_stays_refused():
    assert cr.split_removals("ALLSELECTED()", allselected_as_all=True) is None


def test_the_window_is_placed_and_the_measure_labelled():
    base = _measure("Units Returned", "SUM(source.units)", "SUM(Sales[Units])")
    target = {"table": "Calendar", "column": "Date", ap.ALLSELECTED_KEY: True}
    approx = _measure(
        "WIF Units", "MEASURE(units_returned)", f"CALCULATE([Units Returned], {_SELECTED})",
        removed=[target],
    )
    spec = _spec([base, approx])
    cr.apply_windows({"Sales": spec})
    assert approx in spec.measures
    assert approx.window_spec == [{"order": "Date_month", "range": "all"}]
    assert approx.approximation.startswith(
        "ALLSELECTED('Calendar'[Date]) read as ALL('Calendar'[Date])"
    )
    assert "Date_month" in approx.approximation
    assert not base.approximation, "the exact measure it reads stays exact"


def test_all_over_a_derived_dimension_is_still_refused():
    """The approximation is only for ALLSELECTED: an exact ALL keeps its refusal."""
    base = _measure("Units Returned", "SUM(source.units)")
    exact = _measure(
        "All Units", "MEASURE(units_returned)", removed=[{"table": "Calendar", "column": "Date"}]
    )
    spec = _spec([base, exact])
    cr.apply_windows({"Sales": spec})
    assert exact in spec.untranslatable and "derived dimension" in exact.skip_reason
    assert not exact.approximation


# ── the label propagates; the option off writes nothing ────────────────────────


def test_dependents_inherit_the_label_through_every_level_and_view():
    root = _measure("WIF Units", "MEASURE(units)", approximation="ALLSELECTED read as ALL")
    child = _measure("WIF Sales", "MEASURE(wif_units) * 2", "[WIF Units] * 2")
    grandchild = _measure("Profit Diff", "MEASURE(wif_sales) - 1", "[WIF Sales] - 1")
    other = _measure("Plain", "SUM(source.x)", "SUM(Sales[x])")
    specs = {"Sales": _spec([root, child, other]), "Other": _spec([grandchild], key="Other")}
    changed = ap.inherit(specs)
    assert changed == ["Other", "Sales"]
    assert child.approximation == "through [WIF Units]: ALLSELECTED read as ALL"
    assert grandchild.approximation == "through [WIF Units]: ALLSELECTED read as ALL"
    assert not other.approximation


def test_finish_lists_the_approximations_and_off_writes_nothing():
    root = _measure("WIF Units", "MEASURE(units)", approximation="ALLSELECTED read as ALL")
    child = _measure("WIF Sales", "MEASURE(wif_units) * 2", "[WIF Units] * 2")
    limitations: dict = {}
    ap.finish({"Sales": _spec([root, child])}, {"approximations": "off"}, limitations)
    assert limitations == {} and not child.approximation
    ap.finish({"Sales": _spec([root, child])}, {}, limitations)
    listed = limitations["approximations"]
    assert listed["count"] == 2
    assert listed["by_source"] == {"rule": 1, "inherited": 1}
    assert [r["original_name"] for r in listed["measures"]] == ["WIF Units", "WIF Sales"]


def test_the_comment_and_the_report_say_approximation():
    measure = _measure(
        "WIF Units", "SUM(source.units)", "CALCULATE(SUM(Sales[units]))",
        approximation="ALLSELECTED read as ALL",
    )
    measure.category = "dax"
    yaml_text = emit_yaml(_spec([measure]))
    assert "APPROXIMATION: ALLSELECTED read as ALL" in yaml_text
    lines = ap.report_lines({"approximations": ap.listing({"Sales": _spec([measure])})})
    assert "## Approximated Measures" in lines
    assert any("| Sales | WIF Units | rule | ALLSELECTED read as ALL |" in line for line in lines)
    assert ap.report_lines({}) == []


def test_reconciled_reports_the_approximations_apart():
    answer = {
        "limitations": {
            "approximations": {
                "count": 2,
                "measures": [
                    {"table": "Sales", "measure": "a", "original_name": "A", "approximation": "x"},
                    {"table": "Sales", "measure": "b", "original_name": "B", "approximation": "y"},
                ],
            }
        },
        "specs_summary": {"Sales": {"view_name": "sales_view"}},
        "reconciliation": {
            "views": {"cat.sch.sales_view": {"measures": {"a": {"pct_aligned": 95.0}}}}
        },
    }
    found = ap.reconciled(answer)
    assert found is not None
    assert (found["approximated"], found["compared"], found["at_or_above_bar"]) == (2, 1, 1)
    assert [m["pct_aligned"] for m in found["measures"]] == [95.0, None]
    assert ap.reconciled({"limitations": {}}) is None
