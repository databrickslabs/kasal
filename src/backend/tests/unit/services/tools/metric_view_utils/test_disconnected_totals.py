"""Totals over a table with no relationship to the rest of the measure (``disconnected_totals.py``),
on made-up models: which aggregates become a constant column, which stay a cross-fact gap, and the
source the view gets."""

import copy

import pytest

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.disconnected_totals import (
    MARK,
    add_totals,
    compose_source,
    take_out,
)
from src.services.tools.metric_view_utils.static_ranks import fact_query

COLUMN = "_kasal_total_budget_planned_sum"


def table(name, *, fact=True, aggregates=(), groups=(), sql=""):
    return TableInfo(
        table_name=name,
        source_table=f"main.s.{name.lower()}",
        aggregate_columns=[{"name": a, "source_col": a} for a in aggregates],
        group_by_columns=list(groups),
        calculated_columns=[],
        is_fact=fact,
        full_sql=sql,
    )


TABLES = {
    "Orders": table(
        "Orders", aggregates=["revenue"], groups=["order_id", "shop_id", "day"]
    ),
    "Shop": table("Shop", fact=False, groups=["shop_id", "region"]),
    "Budget": table(
        "Budget",
        aggregates=["planned"],
        groups=["region"],
        sql="SELECT region, SUM(planned) AS planned FROM main.s.budget GROUP BY region",
    ),
}
RELATIONSHIPS = [
    {
        "from_table": "Orders",
        "from_column": "shop_id",
        "to_table": "Shop",
        "to_column": "shop_id",
        "is_active": True,
    },
]


def entry(name, dax, home="Orders"):
    return {
        "measure_name": name.lower().replace(" ", "_"),
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
    }


def mapping(*extra):
    return [
        entry("Revenue", "SUM(Orders[revenue])"),
        entry("Planned", "SUM(Budget[planned])", home="Budget"),
        *extra,
    ]


def test_a_total_over_a_table_with_no_relationship_becomes_a_column_of_the_home():
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], SUM(Budget[planned]))"))
    assert take_out(rows, TABLES, RELATIONSHIPS, {}) == ["Vs Plan"]
    ratio = rows[2]
    assert ratio["dax_expression"] == f"DIVIDE([Revenue], MAX(Orders[{COLUMN}]))"
    assert ratio[MARK]["dax"] == "DIVIDE([Revenue], SUM(Budget[planned]))"
    assert ratio[MARK]["totals"] == [
        {
            "table": "Budget",
            "column": "planned",
            "function": "SUM",
            "column_name": COLUMN,
        }
    ]
    # The plain measures are untouched: each reads one table only.
    assert rows[0]["dax_expression"] == "SUM(Orders[revenue])"
    assert rows[1]["dax_expression"] == "SUM(Budget[planned])"


def test_a_measure_that_is_one_such_total_is_written_out_and_the_measure_moves_home():
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], [Planned])", home="Budget"))
    take_out(rows, TABLES, RELATIONSHIPS, {})
    assert rows[2]["dax_expression"] == f"DIVIDE([Revenue], (MAX(Orders[{COLUMN}])))"
    assert rows[2]["proposed_allocation"] == "Orders"


def test_countrows_and_distinctcount_are_totals_too():
    rows = mapping(
        entry(
            "Per Region",
            "DIVIDE([Revenue], COUNTROWS(Budget)) + DISTINCTCOUNT(Budget[region])",
        )
    )
    take_out(rows, TABLES, RELATIONSHIPS, {})
    names = [t["column_name"] for t in rows[2][MARK]["totals"]]
    assert names == [
        "_kasal_total_budget_rows_countrows",
        "_kasal_total_budget_region_distinctcount",
    ]


@pytest.mark.parametrize(
    "relationships",
    [
        # Budget reaches the fact through Shop: the total depends on the query's filters.
        RELATIONSHIPS
        + [
            {
                "from_table": "Budget",
                "from_column": "region",
                "to_table": "Shop",
                "to_column": "region",
                "is_active": False,
            }
        ],
        # No relationships at all: nothing can be concluded.
        [],
    ],
)
def test_a_table_with_a_relationship_path_stays_a_gap(relationships):
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], SUM(Budget[planned]))"))
    original = copy.deepcopy(rows)
    assert take_out(rows, TABLES, relationships, {}) == []
    assert rows == original


def test_a_total_filtered_on_its_own_table_is_a_column_with_that_where():
    """The CALCULATE filter only restricts the unrelated table's rows: still a constant."""
    dax = 'DIVIDE([Revenue], CALCULATE(SUM(Budget[planned]), Budget[region] = "N"))'
    rows = mapping(entry("Vs Plan", dax))
    assert take_out(rows, TABLES, RELATIONSHIPS, {}) == ["Vs Plan"]
    (total,) = rows[2][MARK]["totals"]
    assert total["column_name"].startswith(f"{COLUMN}_f")
    assert total["where"] == (
        "COALESCE(LOWER(CAST(_kt_t.`region` AS STRING)) = 'n', FALSE)"
    )
    assert rows[2]["dax_expression"] == (
        f"DIVIDE([Revenue], MAX(Orders[{total['column_name']}]))"
    )


@pytest.mark.parametrize(
    ("dax", "reason"),
    [
        # A filter that reads another table, a measure, or depends on the query.
        (
            'DIVIDE([Revenue], CALCULATE(SUM(Budget[planned]), Budget[region] = "N", '
            'Shop[region] = "N"))',
            "reads Shop, another table",
        ),
        (
            "DIVIDE([Revenue], CALCULATE(SUM(Budget[planned]), Budget[planned] > [Revenue]))",
            # [Revenue] is one aggregate, so it is written out before the filter is read.
            "compares with an expression",
        ),
        (
            "DIVIDE([Revenue], CALCULATE(SUM(Budget[planned]), "
            "Budget[region] = SELECTEDVALUE(Shop[region])))",
            "calls SELECTEDVALUE()",
        ),
    ],
)
def test_a_filter_that_is_not_the_tables_own_is_refused_with_the_reason(dax, reason):
    rows = mapping(entry("Vs Plan", dax))
    assert take_out(rows, TABLES, RELATIONSHIPS, {}) == []
    assert rows[2]["dax_expression"] == dax
    assert reason in rows[2]["_disconnected_total_refused"]


def test_a_column_the_table_does_not_have_is_left_as_written():
    dax = "DIVIDE([Revenue], SUM(Budget[missing]))"
    rows = mapping(entry("Vs Plan", dax))
    assert take_out(rows, TABLES, RELATIONSHIPS, {}) == []
    assert rows[2]["dax_expression"] == dax


def test_switched_off():
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], SUM(Budget[planned]))"))
    assert take_out(rows, TABLES, RELATIONSHIPS, {"disconnected_totals": False}) == []


def test_read_mode_takes_the_total_out_too():
    # The source query is kept over the source views (source_template.py).
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], SUM(Budget[planned]))"))
    assert take_out(rows, TABLES, RELATIONSHIPS, {"read_from_source_layer": True}) == [
        "Vs Plan"
    ]


def spec_with(measures, untranslatable=()):
    return MetricViewSpec(
        fact_table_key="Orders",
        source_table="main.s.orders",
        view_name="mv_orders",
        comment="",
        joins=[],
        dimensions=[],
        measures=list(measures),
        untranslatable=list(untranslatable),
    )


def result(name, original, sql, dax):
    return TranslationResult(
        measure_name=name,
        original_name=original,
        sql_expr=sql,
        is_translatable=bool(sql),
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="single_table",
    )


def test_add_totals_adds_the_column_and_gives_the_dax_back():
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], SUM(Budget[planned]))"))
    take_out(rows, TABLES, RELATIONSHIPS, {})
    ratio = result(
        "vs_plan",
        "Vs Plan",
        f"MEASURE(revenue) / NULLIF(MAX(source.{COLUMN}), 0)",
        rows[2]["dax_expression"],
    )
    spec = spec_with([ratio])
    limitations: dict = {}
    assert add_totals({"Orders": spec}, rows, TABLES, limitations, fact_query) == [
        "Orders"
    ]
    total = (
        "SELECT SUM(_kt_t.`planned`) FROM (\n"
        "SELECT region, SUM(planned) AS planned FROM main.s.budget GROUP BY region\n) _kt_t"
    )
    assert spec.source_sql == compose_source(
        "SELECT * FROM main.s.orders", {COLUMN: total}
    )
    assert spec.source_sql.startswith(
        f"SELECT _kt_src.*, ({total}) AS {COLUMN}\nFROM ("
    )
    assert spec.derived_source_columns == [COLUMN]
    assert ratio.dax_expression == "DIVIDE([Revenue], SUM(Budget[planned]))"
    assert (
        rows[2]["dax_expression"] == "DIVIDE([Revenue], SUM(Budget[planned]))"
        and MARK not in rows[2]
    )
    assert limitations["disconnected_totals"][0]["measure"] == "Vs Plan"


def test_add_totals_on_an_untranslated_measure_restores_its_dax_only():
    rows = mapping(entry("Vs Plan", "DIVIDE([Revenue], SUM(Budget[planned]))"))
    take_out(rows, TABLES, RELATIONSHIPS, {})
    gap = result("vs_plan", "Vs Plan", None, rows[2]["dax_expression"])
    spec = spec_with([], [gap])
    assert add_totals({"Orders": spec}, rows, TABLES, {}, fact_query) == []
    assert gap.dax_expression == "DIVIDE([Revenue], SUM(Budget[planned]))"
    assert spec.source_sql == ""
