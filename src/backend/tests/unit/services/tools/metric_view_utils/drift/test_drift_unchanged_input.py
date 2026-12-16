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

from .test_drift_core import BASELINE_YAML, FP_REVENUE, _by, _classify, _pbi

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


def test_a_real_change_is_still_changed():
    stamped = dax_fingerprint(RAW_DAX)
    text = BASELINE_YAML.replace(FP_REVENUE, stamped)
    edited = RAW_DAX.replace("1000", "100")
    got = _by(_classify([_pbi("Revenue", edited)], {"prod.sales.mv_sales": text}))
    assert got["Revenue"].status == D.CHANGED
