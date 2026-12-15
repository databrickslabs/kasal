"""The calendar match probe: the share of fact rows the calendar matches, per window key.

Made-up views and a fake warehouse (no network): the probe reads the deployed definition with
DESCRIBE and counts with one query per view.
"""

import json

import pandas as pd

from src.services.tools.metric_view_utils.reconciliation import calendar_probe as probe

VIEW = "main.shop.ucm_sales"

VIEW_YAML = """version: 1.1
source: main.shop.fact_sales
joins:
  - name: cal
    source: main.shop.calendar
    "on": source.date_id = cal.date_id
dimensions:
  - name: fiscper_key
    expr: TRY_CAST(cal.fiscper AS INT)
  - name: country
    expr: source.country
measures:
  - name: sales
    expr: SUM(source.amount)
  - name: sales_py
    expr: SUM(source.amount)
    window:
      - order: fiscper_key
        range: current
        offset: -1000
        semiadditive: last
"""

PLAIN_YAML = """version: 1.1
source: main.shop.fact_sales
dimensions:
  - name: country
    expr: source.country
measures:
  - name: sales
    expr: SUM(source.amount)
"""


class FakeWarehouse:
    """``execute(sql) -> (DataFrame, err)``: DESCRIBE returns the view's YAML, a COUNT query
    returns ``counts`` (fact rows, then matched rows per key)."""

    def __init__(self, view_text, counts=None, fail_describe=False):
        self.view_text = view_text
        self.counts = counts
        self.fail_describe = fail_describe
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        if sql.startswith("DESCRIBE"):
            if self.fail_describe:
                return None, "no permission"
            doc = {"type": "METRIC_VIEW", "view_text": self.view_text}
            return pd.DataFrame([[json.dumps(doc)]]), ""
        return pd.DataFrame([self.counts]), ""


def test_a_key_that_matches_no_fact_row_is_flagged_with_the_fact_and_the_key():
    warehouse = FakeWarehouse(VIEW_YAML, counts=[1000, 0])
    check = probe.check_calendar_match(warehouse, VIEW)
    assert check["status"] == "warn"
    key = check["keys"][0]
    assert (key["key"], key["fact_rows"], key["matched_rows"]) == (
        "fiscper_key",
        1000,
        0,
    )
    assert key["low"] is True
    assert "main.shop.fact_sales" in check["warning"]
    assert "fiscper_key = TRY_CAST(cal.fiscper AS INT)" in check["warning"]


def test_a_key_that_matches_most_rows_is_not_flagged():
    warehouse = FakeWarehouse(VIEW_YAML, counts=[1000, 990])
    check = probe.check_calendar_match(warehouse, VIEW)
    assert check["status"] == "ok"
    assert check["keys"][0]["matched_share"] == 0.99
    assert check["warning"] == ""


def test_a_share_below_the_threshold_is_flagged_and_one_above_it_is_not():
    below = FakeWarehouse(VIEW_YAML, counts=[1000, 49])
    above = FakeWarehouse(VIEW_YAML, counts=[1000, 50])
    assert probe.check_calendar_match(below, VIEW)["status"] == "warn"
    assert probe.check_calendar_match(above, VIEW)["status"] == "ok"


def test_an_empty_fact_is_not_flagged():
    check = probe.check_calendar_match(FakeWarehouse(VIEW_YAML, counts=[0, 0]), VIEW)
    assert check["status"] == "no_fact_rows"
    assert check["warning"] == ""


def test_one_query_per_view_with_a_count_per_window_key():
    warehouse = FakeWarehouse(VIEW_YAML, counts=[10, 10])
    probe.check_calendar_match(warehouse, VIEW)
    counts = [s for s in warehouse.statements if not s.startswith("DESCRIBE")]
    assert len(counts) == 1
    assert "COUNT(*) AS fact_rows" in counts[0]
    assert "COUNT(TRY_CAST(cal.fiscper AS INT)) AS matched_0" in counts[0]
    assert (
        "LEFT JOIN `main`.`shop`.`calendar` AS `cal` ON source.date_id = cal.date_id"
        in counts[0]
    )


def test_a_view_with_no_window_or_no_join_is_not_probed():
    warehouse = FakeWarehouse(PLAIN_YAML, counts=[1, 1])
    assert probe.check_calendar_match(warehouse, VIEW) == {"status": "no_window"}
    assert all(s.startswith("DESCRIBE") for s in warehouse.statements)


def test_a_failed_describe_is_the_views_status_and_not_an_error():
    warehouse = FakeWarehouse(VIEW_YAML, fail_describe=True)
    check = probe.check_calendar_match(warehouse, VIEW)
    assert check["status"] == "not_checked"
    assert "no row" in check["reason"] or "no permission" in check["reason"]


def test_a_join_that_matches_no_fact_row_says_the_columns_never_meet():
    """The join itself matches nothing (the fact's dates are not in the calendar): the warning
    names the join, not the key format, and the probe counts the join's matches."""
    warehouse = FakeWarehouse(VIEW_YAML, counts=[123, 0, 0])
    check = probe.check_calendar_match(warehouse, VIEW)
    assert check["status"] == "warn"
    assert check["keys"][0]["joined_rows"] == 0
    warning = check["warning"]
    assert "joins the calendar on source.date_id = cal.date_id (cal)" in warning
    assert "fiscper_key = TRY_CAST(cal.fiscper AS INT)" in warning
    assert "calendar does not cover" in warning
    assert "Check the key" not in warning
    counts = [s for s in warehouse.statements if not s.startswith("DESCRIBE")][0]
    assert "COUNT(*) FILTER (WHERE source.date_id = cal.date_id) AS joined_0" in counts


def test_a_join_that_matches_but_a_key_that_is_null_points_at_the_key():
    """The join matches most rows, but the key expression is NULL on them: the key's formats."""
    warehouse = FakeWarehouse(VIEW_YAML, counts=[1000, 0, 900])
    check = probe.check_calendar_match(warehouse, VIEW)
    assert check["status"] == "warn"
    assert check["keys"][0]["joined_rows"] == 900
    assert "only 0 have a value for the key fiscper_key" in check["warning"]
    assert "Check the key's formats" in check["warning"]
    assert "joins the calendar" not in check["warning"]


def test_a_view_whose_join_matches_most_rows_and_key_is_set_is_not_flagged():
    warehouse = FakeWarehouse(VIEW_YAML, counts=[1000, 990, 1000])
    check = probe.check_calendar_match(warehouse, VIEW)
    assert check["status"] == "ok"
    assert check["warning"] == ""


def test_the_run_warnings_name_each_flagged_view():
    views = {
        VIEW: {"calendar_match": {"status": "warn", "warning": "calendar match: ..."}},
        "main.shop.other": {"calendar_match": {"status": "ok", "warning": ""}},
        "main.shop.none": {},
    }
    assert probe.warnings_of(views) == [f"{VIEW}: calendar match: ..."]
