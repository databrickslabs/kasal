"""The calendar rows (``calendar_rows.py``) on small made-up views: the option, the source, the
measures limited to the fact rows, the stated difference and the refusals."""

import pytest

from src.services.tools.metric_view_utils.calendar_rows import (
    CALENDAR_KEY,
    DIFFERENCE,
    FACT_ROW,
    FACT_ROW_DIMENSION,
    add_calendar_rows,
    fact_rows_only,
    parse_mode,
    shows_over_no_rows,
)
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)

ON = {"calendar_rows": "calendar"}
CAL_JOIN = {"name": "cal", "source": "main.s.cal", "on": "source.sold_on = cal.day"}
SHOP_JOIN = {
    "name": "shop",
    "source": "main.s.shop",
    "on": "source.shop_id = shop.shop_id",
}
MONTH = {"name": "day_month", "expr": "DATE_TRUNC('MONTH', TRY_CAST(cal.day AS DATE))"}
YEAR = {"name": "day_year", "expr": "DATE_TRUNC('YEAR', TRY_CAST(cal.day AS DATE))"}
PY = {
    "order": "day_month",
    "range": "current",
    "offset": "-1 year",
    "semiadditive": "last",
}
YTD = [
    {"order": "day_month", "range": "cumulative"},
    {"order": "day_year", "range": "current"},
]


def measure(name, sql, window=None):
    return TranslationResult(
        measure_name=name,
        original_name=name.replace("_", " ").title(),
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category="single_table",
        window_spec=window,
    )


def view(
    measures, *, joins=(SHOP_JOIN, CAL_JOIN), dimensions=(MONTH, YEAR), source_filter=""
):
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="main.s.sales",
        view_name="mv_sales",
        comment="",
        joins=[dict(j) for j in joins],
        dimensions=[dict(d) for d in dimensions],
        measures=list(measures),
        untranslatable=[],
        source_filter=source_filter,
        fact_columns=["sold_on", "shop_id", "amount", "gross"],
    )


def sales_view(**kw):
    return view(
        [
            measure("amount", "SUM(COALESCE(source.amount, 0))"),
            measure("gross", "SUM(source.gross)"),
            measure("orders", "COUNT(*)"),
            measure("discount_pct", "1 - MEASURE(amount) / NULLIF(MEASURE(gross), 0)"),
            measure("amount_py", "MEASURE(amount)", PY),
            measure("amount_ytd", "(MEASURE(amount))", YTD),
        ],
        **kw,
    )


@pytest.mark.parametrize(
    "raw, mode",
    [
        (None, "off"),
        ("", "off"),
        (False, "off"),
        ("off", "off"),
        (" Calendar ", "calendar"),
    ],
)
def test_parse_mode(raw, mode):
    assert parse_mode(raw) == mode


def test_parse_mode_refuses_an_unknown_value():
    with pytest.raises(ValueError, match="calendar_rows must be one of off, calendar"):
        parse_mode("shifted")


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("COUNT(*)", f"NULLIF(COUNT(*) FILTER (WHERE source.{FACT_ROW} = 1), 0)"),
        (
            "SUM(COALESCE(source.x, 0))",
            f"SUM(COALESCE(source.x, 0)) FILTER (WHERE source.{FACT_ROW} = 1)",
        ),
        (
            "SUM(source.x) FILTER (WHERE source.k = 'a' OR source.k = 'b')",
            f"SUM(source.x) FILTER (WHERE (source.k = 'a' OR source.k = 'b') AND (source.{FACT_ROW} = 1))",
        ),
        ("MEASURE(a) / NULLIF(MEASURE(b), 0)", "MEASURE(a) / NULLIF(MEASURE(b), 0)"),
        # A total of a table with no relationship is on every row, the calendar's too.
        ("MAX(source._kasal_total_t_c_sum)", "MAX(source._kasal_total_t_c_sum)"),
        (
            "try_sum(source.x)",
            f"try_sum(source.x) FILTER (WHERE source.{FACT_ROW} = 1)",
        ),
    ],
)
def test_fact_rows_only(sql, expected):
    assert fact_rows_only(sql) == expected


@pytest.mark.parametrize(
    "sql", ["SUM(source.x) OVER (PARTITION BY source.y)", "SUM(source.x"]
)
def test_fact_rows_only_refuses_what_it_cannot_limit(sql):
    assert fact_rows_only(sql) is None


def test_option_off_changes_nothing():
    spec = sales_view()
    before = [m.sql_expr for m in spec.measures]
    limitations: dict = {}
    assert add_calendar_rows({"Sales": spec}, {}, limitations) == []
    assert [m.sql_expr for m in spec.measures] == before
    assert spec.source_sql == "" and limitations == {}
    assert spec.joins[1]["on"] == "source.sold_on = cal.day"


def test_option_on_builds_the_source_the_join_and_the_measures():
    spec = sales_view(source_filter="source.amount > 0")
    limitations: dict = {}
    assert add_calendar_rows({"Sales": spec}, ON, limitations) == ["Sales"]
    # Every fact row once (with the view's filter), and one row per calendar key without one.
    assert spec.source_sql == (
        f"SELECT _cr_f.*, COALESCE(_cr_f.sold_on, _cr_c._cr_key) AS {CALENDAR_KEY}\n"
        f"FROM (SELECT _cr_b.*, 1 AS {FACT_ROW} FROM (\n"
        "SELECT * FROM (\nSELECT * FROM main.s.sales\n) _rk_f WHERE source.amount > 0\n"
        ") _cr_b) _cr_f\n"
        "FULL OUTER JOIN (SELECT DISTINCT _cr_cs.day AS _cr_key FROM main.s.cal _cr_cs) _cr_c\n"
        "  ON _cr_f.sold_on = _cr_c._cr_key"
    )
    assert spec.source_filter == ""
    assert spec.joins[1]["on"] == f"source.{CALENDAR_KEY} = cal.day"
    assert spec.joins[0]["on"] == SHOP_JOIN["on"]  # other joins are unchanged
    assert {FACT_ROW, CALENDAR_KEY} <= set(spec.derived_source_columns)
    sql = {m.measure_name: m.sql_expr for m in spec.measures}
    assert (
        sql["amount"]
        == f"SUM(COALESCE(source.amount, 0)) FILTER (WHERE source.{FACT_ROW} = 1)"
    )
    assert sql["orders"] == f"NULLIF(COUNT(*) FILTER (WHERE source.{FACT_ROW} = 1), 0)"
    # 1 - DIVIDE(blank, blank) is 1 in DAX.
    assert (
        sql["discount_pct"]
        == "(1 - COALESCE(MEASURE(amount) / NULLIF(MEASURE(gross), 0), 0))"
    )
    # The prior year reads the calendar's window at one month, the fact's otherwise
    # (calendar_row_offsets); its helpers keep the window.
    month = MONTH["expr"]
    assert sql["amount_py"] == (
        f"CASE WHEN MIN({month}) = MAX({month}) THEN MEASURE(amount_py_calendar_rows) "
        "ELSE MEASURE(amount_py_fact_rows) END"
    )
    assert (
        sql["amount_py_calendar_rows"]
        == sql["amount_py_fact_rows"]
        == "MEASURE(amount)"
    )
    assert limitations["calendar_rows"] == [
        {
            "view": "Sales",
            "status": "calendar rows added",
            "join": "cal",
            "fact_column": "sold_on",
            "calendar_key": "day",
            "fact_row_dimension": FACT_ROW_DIMENSION,
            "offset_windows_on_fact_rows": "amount_py",
        }
    ]
    # The dimension a query grouped by a dimension that is not the calendar's filters on (= 1).
    dims = {d["name"]: d["expr"] for d in spec.dimensions}
    assert dims[FACT_ROW_DIMENSION] == f"COALESCE(source.{FACT_ROW}, 0)"
    assert dims["kasal_fact_day_month"] == (
        f"CASE WHEN source._kasal_fact_row = 1 THEN {month} END"
    )


def test_only_a_measure_that_is_not_blank_over_no_rows_states_the_difference():
    spec = sales_view()
    add_calendar_rows({"Sales": spec}, ON, {})
    stated = {m.measure_name: m.stated_difference for m in spec.measures}
    assert stated["discount_pct"] == DIFFERENCE
    assert stated["amount"] == stated["orders"] == ""
    # The prior year keeps its window's difference, now that its window is in its helpers.
    assert stated["amount_py"].startswith(
        "prior year: correct only when grouped by day_month"
    )


def test_shows_over_no_rows_follows_measure_references():
    measures = [
        measure("a", f"SUM(source.x) FILTER (WHERE source.{FACT_ROW} = 1)"),
        measure(
            "ratio_or_zero",
            "CASE WHEN NULLIF(MEASURE(a), 0) IS NULL THEN 0 ELSE MEASURE(a) / MEASURE(a) END",
        ),
        measure("plus_one", "MEASURE(ratio_or_zero) + 1"),
        measure("window", "MEASURE(a)", PY),
        measure("from_window", "COALESCE(MEASURE(window), 0)"),
    ]
    assert [m.measure_name for m in shows_over_no_rows(measures)] == [
        "ratio_or_zero",
        "plus_one",
    ]


@pytest.mark.parametrize(
    "spec, reason",
    [
        (
            view([measure("amount", "SUM(source.amount)")]),
            "no window measure: nothing orders by the calendar",
        ),
        (
            view(
                [
                    measure(
                        "amount_py",
                        "MEASURE(amount)",
                        {"order": "fiscper_key", "range": "current", "offset": -1000},
                    )
                ],
                dimensions=[
                    {"name": "fiscper_key", "expr": "TRY_CAST(source.fiscper AS INT)"}
                ],
            ),
            "the windows order by a column of the fact, not by a calendar join",
        ),
        (
            view(
                [
                    measure("amount_py", "MEASURE(amount)", PY),
                    measure("ranked", "SUM(source.amount) OVER (ORDER BY 1)"),
                ]
            ),
            "[Ranked] cannot be limited to the fact rows",
        ),
        (
            view(
                [measure("amount_py", "MEASURE(amount)", PY)],
                joins=[
                    SHOP_JOIN,
                    {
                        **CAL_JOIN,
                        "on": "source.sold_on = cal.day AND source.shop_id = cal.shop",
                    },
                ],
            ),
            "the join cal is not one equality on a column of the fact",
        ),
    ],
)
def test_a_view_it_cannot_give_calendar_rows_is_left_as_it_is(spec, reason):
    before = [m.sql_expr for m in spec.measures]
    limitations: dict = {}
    assert add_calendar_rows({"Sales": spec}, ON, limitations) == []
    assert [m.sql_expr for m in spec.measures] == before and spec.source_sql == ""
    assert limitations["calendar_rows"] == [
        {"view": "Sales", "status": "not added", "reason": reason}
    ]


def test_read_mode_adds_them_with_a_template_for_the_source_views():
    # The binding fills the template in with the source views (source_template.py).
    spec = sales_view()
    limitations: dict = {}
    assert add_calendar_rows(
        {"Sales": spec}, {**ON, "read_from_source_layer": True}, limitations
    ) == ["Sales"]
    assert limitations["calendar_rows"][0]["status"] == "calendar rows added"
    assert "{{kasal:fact}}" in spec.source_template
    assert spec.source_template_tables[0][0] == "join:cal"
