"""An unchanged Power BI model reports no drift.

Two false positives seen live on a customer model: measures whose DAX has
date-window scaffolding variables or a ``BLANK()`` read as "changed" (the
generator stamped the precleaned DAX, the monitor hashed the raw DAX), and a
dimension's measures read as "new" in a fact view (allocation voting).
"""

from src.services.tools.metric_view_utils.dax_preclean import preclean_dax
from src.services.tools.metric_view_utils.drift import diff as D
from src.services.tools.metric_view_utils.drift.fingerprint import (
    dax_fingerprint,
    normalize_dax,
)

from .test_drift_core import (
    BASELINE_YAML,
    DAX_COST,
    DAX_MARGIN,
    DAX_REVENUE,
    FP_REVENUE,
    _by,
    _classify,
    _pbi,
)

RAW_DAX = (
    "var std = CALCULATE([F_Start_date])\n"
    "var etd= CALCULATE([F_End_date])\n"
    "return\n"
    "  DIVIDE(SUM(Sales[Amount]), 1000, BLANK())"
)


def _legacy_fingerprint(dax):
    """What ``dax_fingerprint`` returned before it included the preclean."""
    import hashlib

    return "dax#" + hashlib.sha256(normalize_dax(dax).encode()).hexdigest()[:8]


def test_raw_and_precleaned_dax_have_one_fingerprint():
    assert dax_fingerprint(RAW_DAX) == dax_fingerprint(preclean_dax(RAW_DAX))
    assert dax_fingerprint(RAW_DAX) != dax_fingerprint(
        "DIVIDE(SUM(Sales[Amount]), 100, BLANK())"
    )


def test_a_measure_stamped_from_precleaned_dax_is_unchanged_against_raw_dax():
    # The generator stamps the DAX the translator kept: precleaned.
    stamped = _legacy_fingerprint(preclean_dax(RAW_DAX))
    assert stamped != _legacy_fingerprint(RAW_DAX)  # the bug: two hashes
    text = BASELINE_YAML.replace(FP_REVENUE, stamped)

    got = _by(_classify([_pbi("Revenue", RAW_DAX)], {"prod.sales.mv_sales": text}))

    assert got["Revenue"].status == D.UNCHANGED


def test_a_view_stamped_before_the_preclean_from_raw_dax_still_reads_unchanged():
    text = BASELINE_YAML.replace(FP_REVENUE, _legacy_fingerprint(RAW_DAX))
    got = _by(_classify([_pbi("Revenue", RAW_DAX)], {"prod.sales.mv_sales": text}))
    assert got["Revenue"].status == D.UNCHANGED


def _alloc(name, dax, primary, *others):
    measure = _pbi(name, dax, alloc=primary)
    measure["all_allocations"] = [{"table": t} for t in (primary, *others)]
    return measure


def test_only_the_primary_allocation_votes_and_places_a_new_measure():
    """Live: deployed fact measures filtered on the calendar carried
    ``C_Dim_calendar`` as a secondary allocation, so the calendar voted for the
    fact view and 29 calendar measures (never generated) read as new there."""
    measures = [
        _alloc("Revenue", DAX_REVENUE, "FactSales", "C_Dim_calendar"),
        _alloc("Margin %", DAX_MARGIN, "FactSales", "C_Dim_calendar"),
        _alloc("Selected Period", "MAX(C_Dim_calendar[Date])", "C_Dim_calendar"),
        _alloc("Losses", "SUM(Losses[Value])", "FactLosses", "C_Dim_calendar"),
        _alloc("Cost", DAX_COST, "FactSales", "C_Dim_calendar"),
    ]
    got = _by(_classify(measures))

    assert got["Selected Period"].status == D.UNASSIGNED
    assert got["Losses"].status == D.UNASSIGNED  # its secondary is not its home
    assert got["Cost"].status == D.NEW
    assert got["Cost"].view == "prod.sales.mv_sales"


def test_the_proposed_allocation_is_primary_even_when_listed_later():
    from src.services.tools.metric_view_utils.drift.matcher import to_pbi_measures

    measure = _pbi("Cost", DAX_COST, alloc="FactSales")
    measure["all_allocations"] = [{"table": "C_Dim_calendar"}, {"table": "FactSales"}]
    (pbi,) = to_pbi_measures([measure])
    assert pbi.primary == "FactSales"
    assert pbi.allocations == ["FactSales", "C_Dim_calendar"]


RECORDING_YAML = BASELINE_YAML.replace(
    "source: prod.sales.fact_sales\n",
    "source: prod.sales.fact_sales\n\n"
    "comment: |-\n"
    "  SALES — UC Metric View (FactSales)\n"
    "  1 untranslatable DAX measures (documented below)\n\n"
    "  Untranslatable:\n"
    "    DPMO_Actual — LLM declined [unsupported] — needs EDGE_Measure[Edge]\n",
).replace(
    '    comment: "PBI: Units"',
    '    comment: "Plant branch of geo-selector SWITCH [Plant_Comp Value] — x"',
)


def test_measures_the_view_records_are_neither_new_nor_translated_again():
    from src.services.tools.metric_view_utils.drift import run_drift_check

    from .test_drift_core import _fake_generator, _sql_fn_for

    calls: list = []
    measures = [
        _pbi("Revenue", DAX_REVENUE),
        _pbi("DPMO_Actual", "[Edge All DPMO] * 1"),
        _pbi("Plant_Comp Value", "SWITCH(TRUE(), ISFILTERED(P[x]), [A], [B])"),
    ]
    report = run_drift_check(
        ["prod.sales.mv_sales"],
        {"measures_json": measures},
        sql_fn=_sql_fn_for({"prod.sales.mv_sales": RECORDING_YAML}),
        generate_fn=_fake_generator(calls),
    )

    assert calls == []
    summary = report["summary"]
    assert (summary["new_in_pbi"], summary["changed_in_pbi"]) == (0, 0)
    assert summary["recorded_untranslatable"] == 2
    notes = {
        m["original_name"]: m.get("note", "") for m in report["views"][0]["measures"]
    }
    assert "untranslatable" in notes["DPMO_Actual"]
    assert "SWITCH" in notes["Plant_Comp Value"]


def test_a_real_change_is_still_changed():
    stamped = dax_fingerprint(RAW_DAX)
    text = BASELINE_YAML.replace(FP_REVENUE, stamped)
    edited = RAW_DAX.replace("1000", "100")
    got = _by(_classify([_pbi("Revenue", edited)], {"prod.sales.mv_sales": text}))
    assert got["Revenue"].status == D.CHANGED
