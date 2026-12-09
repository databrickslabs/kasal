"""A view is still compared when its dimension has different types on the two sides, and when
one of its Power BI measures raises an error.

Both used to end the comparison of the whole view: pandas refuses to merge a text key with an
integer key, and Power BI fails a query when any one of its measures fails.
"""

import json

import pandas as pd
import pytest

from src.services.tools.metric_view_utils import reconciliation as r
from src.services.tools.metric_view_utils.reconciliation.key_types import (
    align_key_types,
    key_text,
)
from src.services.tools.metric_view_utils.reconciliation.pbi_errors import (
    is_measure_error,
    power_bi_error_text,
)
from src.services.tools.metric_view_utils.reconciliation.review_list import (
    _compared_rows,
)

MONTH_TIME = {
    "grain": "month",
    "ucmv": {"mode": "column", "name": "fiscper"},
    "pbi_column": "fiscper",
    "pbi_table": "Calendar",
}
PERIODS = ["2025001", "2025002"]
VALUES = {"m1": 1.0, "m2": 2.0, "m3": 3.0, "m4": 4.0, "m5": 5.0}


def _mapping(measures: list[dict], time_dimension: dict | None = None) -> r.UCMVMapping:
    return r.load_mapping_dict(
        {
            "ucmv_table": "cat.sch.fact_sales",
            "pbi_semantic_model_id": "model-1",
            "pbi_fact_table": "Sales",
            "time_dimension": time_dimension or MONTH_TIME,
            "default_dimension": "plant",
            "dimensions": {
                "plant": {
                    "ucmv_column": "plant",
                    "pbi_dim_table": "Plant",
                    "pbi_dim_column": "plant",
                }
            },
            "measures": measures,
        }
    )


def _direct(name: str, **extra: object) -> dict:
    return {
        "ucmv_measure": name,
        "pbi_kind": "direct",
        "pbi_measure": name.upper(),
        **extra,
    }


class _Pbi:
    """PBI executor fake: ``handler(dax) -> (df, err)``; records every query."""

    def __init__(self, handler) -> None:
        self.handler = handler
        self.calls: list[str] = []

    def execute(self, model_id: str, dax: str):
        self.calls.append(dax)
        return self.handler(dax)


def _asked(dax: str) -> list[str]:
    return [m for m in VALUES if f'"{m}", ' in dax]


def _rows(dax: str, members: list[object]) -> pd.DataFrame:
    periods = [p for p in PERIODS if f'"{p}"' in dax] or PERIODS
    return pd.DataFrame(
        [
            {
                "Plant[plant]": member,
                "Calendar[fiscper]": period,
                **{m: VALUES[m] for m in _asked(dax)},
            }
            for member in members
            for period in periods
        ]
    )


CALC_ERROR = "HTTP 400: " + json.dumps(
    {
        "error": {
            "code": "DatasetExecuteQueriesError",
            "pbi.error": {
                "code": "DatasetExecuteQueriesError",
                "details": [
                    {
                        "code": "DetailsMessage",
                        "detail": {
                            "type": 1,
                            "value": "MdxScript(Model) (3, 9) Calculation error in "
                            "measure 'Sales'[M3]: DAX comparison operations do not "
                            "support comparing values of type Integer with values "
                            "of type Text.",
                        },
                    },
                    {"code": "AnalysisServicesErrorCode", "detail": {"value": "3241"}},
                ],
            },
        }
    }
)


# ── 5a: a text key against an integer key ────────────────────────────────────


def _sides(ucmv_keys: list[object], pbi_keys: list[object]):
    ucmv = pd.DataFrame(
        {"plant": ucmv_keys, "period": "2025001", "m1": [1.0] * len(ucmv_keys)}
    )
    pbi = pd.DataFrame(
        {"plant": pbi_keys, "period": "2025001", "m1": [1.0] * len(pbi_keys)}
    )
    return ucmv, pbi


def test_the_merge_that_used_to_stop_the_view():
    ucmv, pbi = _sides([100, 200], ["100", "200"])
    with pytest.raises(ValueError, match="merge on"):
        ucmv.merge(pbi, on=["plant", "period"], how="outer")


def test_an_integer_key_and_its_text_spelling_are_compared_as_text():
    ucmv, pbi = _sides([100, 200], ["100", "200"])
    mapping = _mapping([_direct("m1")])
    wide = r.compare(ucmv, pbi, mapping, "plant", [2025])
    assert list(wide["plant"]) == ["100", "200"]
    assert list(wide["m1_delta"]) == [0.0, 0.0]
    summary = r.summarize(r.to_long_format(wide, mapping, "plant"))
    assert float(summary.iloc[0]["pct_aligned"]) == 100.0


def test_the_note_names_both_types_and_counts_the_keys_without_quoting_one():
    ucmv, pbi = _sides([100, 200], ["100", "300", "0400"])
    _left, _right, note = align_key_types(ucmv, pbi, "plant")
    assert note == (
        "dimension 'plant' is number in the metric view and text in Power BI; "
        "its values were compared as text (1 of 4 distinct values found on both sides)"
    )
    for value in ("100", "200", "300", "0400"):
        assert value not in note.replace("1 of 4", "")


def test_text_on_the_metric_view_side_and_numbers_in_power_bi():
    ucmv, pbi = _sides(["7", "8"], [7.0, 8.0])
    left, right, note = align_key_types(ucmv, pbi, "plant")
    assert list(right["plant"]) == ["7", "8"] and list(left["plant"]) == ["7", "8"]
    assert "text in the metric view and number in Power BI" in str(note)


def test_same_types_are_left_alone_and_get_no_note():
    for ucmv_keys, pbi_keys in (
        ([1, 2], [1, 2]),
        (["a", "b"], ["a", "c"]),
        ([1, 2], [1.0, 3.0]),
    ):
        ucmv, pbi = _sides(ucmv_keys, pbi_keys)
        left, right, note = align_key_types(ucmv, pbi, "plant")
        assert note is None
        assert left is ucmv and right is pbi
        left.merge(right, on=["plant", "period"], how="outer")


def test_numbers_read_into_an_object_column_are_numbers():
    ucmv, pbi = _sides([1, 2], [1, 2])
    pbi["plant"] = pbi["plant"].astype(object)
    left, right, note = align_key_types(ucmv, pbi, "plant")
    assert note is None
    assert len(left.merge(right, on=["plant", "period"])) == 2


def test_a_side_without_rows_or_with_blank_keys_only_does_not_stop_the_merge():
    ucmv, _ = _sides([1, 2], [])
    empty = pd.DataFrame({"plant": pd.Series([], dtype=object), "period": [], "m1": []})
    blank = pd.DataFrame({"plant": [None], "period": ["2025001"], "m1": [1.0]})
    for other in (empty, blank):
        left, right, note = align_key_types(ucmv, other, "plant")
        assert note is None
        left.merge(right, on=["plant", "period"], how="outer")


def test_a_blank_key_stays_blank_and_a_whole_number_loses_its_decimal_part():
    assert key_text(None) is None and key_text(float("nan")) is None
    assert key_text(100.0) == "100" and key_text(1.5) == "1.5" and key_text(7) == "7"
    assert key_text("0100") == "0100"


def test_power_bi_frames_of_one_view_with_different_key_types_still_merge():
    """Two queries of one view (different fixed filters) can come back with the key as a
    number in one and as text in the other."""
    mapping = _mapping(
        [
            _direct("m1"),
            _direct(
                "m2",
                extra_filter=[{"table": "Sales", "column": "kind", "values": ["A"]}],
            ),
        ]
    )

    def handler(dax):
        members: list[object] = [100] if '"m1", ' in dax else ["100"]
        return _rows(dax, members), None

    out, _report = r.run_pbi_queries_reported(
        _Pbi(handler), "model-1", mapping, "plant", [100], context_periods=PERIODS
    )
    assert len(out) == 2 and out["m1"].notna().all() and out["m2"].notna().all()


# ── 5b: one measure that raises an error in Power BI ─────────────────────────


def test_one_erroring_measure_is_named_and_the_others_are_compared():
    mapping = _mapping([_direct(name) for name in VALUES])

    def handler(dax):
        if "m3" in _asked(dax):
            return pd.DataFrame(), CALC_ERROR
        return _rows(dax, ["P1"]), None

    pbi = _Pbi(handler)
    out, report = r.run_pbi_queries_reported(
        pbi, "model-1", mapping, "plant", ["P1"], context_periods=PERIODS
    )
    assert set(report.errored) == {"m3"}
    assert "Calculation error in measure 'Sales'[M3]" in report.errored["m3"]
    assert "DatasetExecuteQueriesError" not in report.errored["m3"]
    assert not report.timed_out
    for name in ("m1", "m2", "m4", "m5"):
        assert list(out[name]) == [VALUES[name]] * 2
    assert out["m3"].isna().all()
    # 1 query for all five, then halves: far fewer than one query per measure and period.
    assert len(pbi.calls) <= 7


def test_two_erroring_measures_are_both_found():
    mapping = _mapping([_direct(name) for name in VALUES])
    bad = {"m1", "m4"}

    def handler(dax):
        hit = bad & set(_asked(dax))
        if hit:
            return pd.DataFrame(), f"Calculation error in measure {sorted(hit)[0]}"
        return _rows(dax, ["P1"]), None

    out, report = r.run_pbi_queries_reported(
        _Pbi(handler), "model-1", mapping, "plant", ["P1"], context_periods=PERIODS
    )
    assert set(report.errored) == bad
    assert out["m2"].notna().all() and out["m3"].notna().all()


def test_when_every_measure_errors_the_view_fails_with_power_bis_text():
    mapping = _mapping([_direct("m1"), _direct("m2")])
    with pytest.raises(RuntimeError, match="DAX query failed.*Calculation error"):
        r.run_pbi_queries_reported(
            _Pbi(lambda dax: (pd.DataFrame(), CALC_ERROR)),
            "model-1",
            mapping,
            "plant",
            ["P1"],
            context_periods=PERIODS,
        )


def test_an_error_no_measure_caused_is_not_split():
    mapping = _mapping([_direct(name) for name in VALUES])
    pbi = _Pbi(lambda dax: (pd.DataFrame(), "HTTP 401: token expired"))
    with pytest.raises(RuntimeError, match="DAX query failed"):
        r.run_pbi_queries_reported(
            pbi, "model-1", mapping, "plant", ["P1"], context_periods=PERIODS
        )
    assert len(pbi.calls) == 1
    assert not is_measure_error("HTTP 429: too many requests")
    assert not is_measure_error("The query timed out")
    assert not is_measure_error(None)
    assert is_measure_error(CALC_ERROR)


def test_a_half_that_times_out_goes_to_the_retry_ladder():
    mapping = _mapping([_direct(name) for name in ("m1", "m2", "m3", "m4")])

    def handler(dax):
        asked = _asked(dax)
        if "m4" in asked:
            return pd.DataFrame(), CALC_ERROR
        if len(asked) > 1:
            return pd.DataFrame(), "The query timed out"
        return _rows(dax, ["P1"]), None

    out, report = r.run_pbi_queries_reported(
        _Pbi(handler), "model-1", mapping, "plant", ["P1"], context_periods=PERIODS
    )
    assert set(report.errored) == {"m4"} and not report.timed_out
    assert out["m1"].notna().all() and out["m2"].notna().all()
    assert out["m3"].notna().all()


def test_power_bis_message_is_taken_out_of_the_error_body():
    text = power_bi_error_text(CALC_ERROR)
    assert text.startswith("MdxScript(Model) (3, 9) Calculation error")
    assert "3241" not in text  # the numeric error code is not a message
    assert power_bi_error_text("  plain\n text ") == "plain text"
    assert len(power_bi_error_text("x" * 2000)) == 500


def test_the_view_report_names_the_erroring_measure_and_scores_the_rest():
    compared = r.load_mapping_dict(_RAW_ONE_MEASURE)
    long_df = r.to_long_format(
        r.compare(
            pd.DataFrame({"plant": ["P1"], "period": ["2025001"], "m1": [1.0]}),
            pd.DataFrame({"plant": ["P1"], "period": ["2025001"], "m1": [1.0]}),
            compared,
            "plant",
            [2025],
        ),
        compared,
        "plant",
    )
    report = r.build_view_report(
        long_df,
        compared,
        "plant",
        r.ViewOptions(),
        r.ViewRunInfo(
            errored={"m2": "Calculation error in measure 'Sales'[M2]"},
            key_note="dimension 'plant' is number in the metric view and text in "
            "Power BI; its values were compared as text (1 of 1 distinct values "
            "found on both sides)",
        ),
    )
    assert report["pbi_error_measures"] == {
        "m2": "Calculation error in measure 'Sales'[M2]"
    }
    assert report["summary"]["measures_pbi_error"] == 1
    assert report["summary"]["total_measures"] == 1
    assert report["measures"]["m1"]["pct_aligned"] == 100.0
    assert "compared as text" in report["dimension_compared_as_text"]


_RAW_ONE_MEASURE = {
    "ucmv_table": "cat.sch.fact_sales",
    "pbi_semantic_model_id": "model-1",
    "pbi_fact_table": "Sales",
    "time_dimension": MONTH_TIME,
    "default_dimension": "plant",
    "dimensions": {
        "plant": {
            "ucmv_column": "plant",
            "pbi_dim_table": "Plant",
            "pbi_dim_column": "plant",
        }
    },
    "measures": [_direct("m1")],
}


def test_a_view_without_these_problems_reports_neither():
    compared = r.load_mapping_dict(_RAW_ONE_MEASURE)
    frame = pd.DataFrame({"plant": ["P1"], "period": ["2025001"], "m1": [1.0]})
    long_df = r.to_long_format(
        r.compare(frame, frame, compared, "plant", [2025]), compared, "plant"
    )
    report = r.build_view_report(
        long_df, compared, "plant", r.ViewOptions(), r.ViewRunInfo()
    )
    assert "pbi_error_measures" not in report
    assert "dimension_compared_as_text" not in report
    assert report["summary"]["measures_pbi_error"] == 0


def test_the_review_list_gives_power_bis_error_as_the_reason():
    yaml_text = (
        "version: 1.1\nsource: cat.sch.sales\nmeasures:\n"
        "- name: m1\n  expr: SUM(source.a)\n"
        "- name: m2\n  expr: SUM(source.b)\n"
    )
    report = {
        "measures": {
            "m1": {"pct_aligned": 100.0, "cells_total": 2, "cells_aligned": 2}
        },
        "pbi_error_measures": {"m2": "Calculation error in measure 'Sales'[M2]"},
    }
    rows = {
        row["measure"]: row
        for row in _compared_rows("v", yaml_text, report, {}, 90.0, {})
    }
    assert rows["m1"]["status"] == "reconciled"
    assert rows["m2"]["status"] == "not_compared"
    assert rows["m2"]["reason"].startswith(
        "the measure raises an error in Power BI: Calculation error"
    )
