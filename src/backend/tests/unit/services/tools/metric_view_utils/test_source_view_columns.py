"""The columns of a source-layer view, read off its DDL (``source_view_columns``), and the offline
check of the metric-view references against them (``source_layer_check``).

The shapes are the ones the generator emits: a native query's select list, the dedup wrapper
(``SELECT * EXCEPT (_kasal_rn) FROM (SELECT *, ROW_NUMBER() ...)``), a ``WITH src AS (...)``
base with calculated columns, embedded rows (``VALUES ... AS _embedded(cols)``)."""

import pytest

from src.services.tools.metric_view_utils.source_layer_check import (
    check_source_layer_references,
)
from src.services.tools.metric_view_utils.source_view_columns import (
    declared_source_columns,
    output_columns,
    view_columns,
)


def _ddl(body: str, name: str = "src_t", materialized: bool = True) -> str:
    kind = "MATERIALIZED VIEW" if materialized else "VIEW"
    return (
        f"CREATE OR REPLACE {kind} `c`.`s`.`{name}`\n"
        "  COMMENT 'Source layer for PBI table T — read the metric view off this.'\n"
        f"AS\n{body}"
    )


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT a, t.b, c AS d, `x y` FROM cat.sch.t", ["a", "b", "d", "x y"]),
        ("select distinct fiscper, fiscper3 as Month FROM t", ["fiscper", "Month"]),
        ("SELECT sum(v) total FROM t", ["total"]),
        ("SELECT CASE WHEN a THEN 1 ELSE 0 END AS flag FROM t", ["flag"]),
        # A star through a subquery and a CTE, an EXCEPT, an added column.
        ("SELECT * FROM (SELECT a, b FROM t) _src", ["a", "b"]),
        (
            "WITH src AS (SELECT a, b FROM t)\nSELECT *, a + 1 AS c FROM src",
            ["a", "b", "c"],
        ),
        (
            "SELECT * EXCEPT (_kasal_rn) FROM (SELECT *, ROW_NUMBER() OVER "
            "(PARTITION BY a ORDER BY a) AS _kasal_rn FROM (SELECT a, b FROM t) k) d "
            "WHERE _kasal_rn = 1",
            ["a", "b"],
        ),
        # Embedded rows, several of them (their commas are not FROM items).
        (
            "SELECT `Time Period`, CAST(Index AS BIGINT) AS Index FROM ("
            "SELECT `Time Period`, Index FROM VALUES ('MTD', '1'), ('YTD', '2') "
            "AS _embedded(`Time Period`, Index)) _src",
            ["Time Period", "Index"],
        ),
        # A set operation is named by its first branch.
        ("SELECT a, b FROM t UNION SELECT '0', 'x' FROM t", ["a", "b"]),
        # The qualified star of one of several joined sources.
        (
            "WITH base AS (SELECT a, b FROM t)\nSELECT base.*, j.c AS c FROM base "
            "LEFT JOIN cat.sch.j j ON base.a = j.a",
            ["a", "b", "c"],
        ),
        # Comments, a TODO calculated column among them, are not select items.
        ("SELECT a, -- TODO calc column 'x'\n /* b, */ c FROM t", ["a", "c"]),
    ],
)
def test_output_columns_of_the_emitted_shapes(sql, expected):
    assert output_columns(sql) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM cat.sch.physical",  # a table: its columns are not in the DDL
        "SELECT * EXCEPT (a) FROM (SELECT * FROM cat.sch.t) x",
        "SELECT a + b FROM t",  # an unnamed expression
        "SELECT * FROM a JOIN b ON a.k = b.k",  # a star over two sources
    ],
)
def test_unknown_columns_are_none_never_a_guess(sql):
    assert output_columns(sql) is None


def test_view_columns_reads_the_body_after_the_header():
    assert view_columns(_ddl("SELECT a, b FROM t")) == ["a", "b"]
    assert view_columns("not a view") is None


def test_declared_columns_list_every_emitted_view_and_leave_out_a_failed_one():
    ddl_map = {
        "Known": {"ddl": _ddl("SELECT a FROM t"), "todo_steps": [], "error": None},
        "Unknown": {"ddl": _ddl("SELECT * FROM cat.sch.t"), "error": None},
        "Failed": {"ddl": "", "error": "no source"},
    }
    assert declared_source_columns(ddl_map) == {"Known": ["a"], "Unknown": []}


LAYER = {
    "Fact": {"ddl": _ddl("SELECT k, amount FROM t", "src_fact"), "error": None},
    "Dim": {"ddl": _ddl("SELECT k, MonthName FROM d", "src_dim"), "error": None},
    "Raw": {"ddl": _ddl("SELECT * FROM cat.sch.raw", "src_raw"), "error": None},
}

GOOD = """
version: '1.1'
source: c.s.src_fact
joins:
  - name: dim
    source: c.s.src_dim
    "on": source.k = dim.k
dimensions:
  - name: month_name
    expr: dim.MonthName
measures:
  - name: amount
    expr: SUM(source.amount)
"""


def test_a_view_whose_references_resolve_has_no_problem():
    report = check_source_layer_references({"Fact": GOOD}, LAYER)
    assert report["problems"] == {}
    assert report["views_checked"] == 1


def test_each_reference_a_view_lacks_is_named():
    bad = GOOD.replace("dim.MonthName", "dim.month_name").replace(
        "source.amount", "source.past_flag"
    )
    report = check_source_layer_references({"Fact": bad}, LAYER)
    assert report["problems"]["Fact"] == [
        "dimension month_name reads dim.month_name, which src_dim does not have",
        "measure amount reads source.past_flag, which src_fact does not have",
    ]


def test_a_combined_view_s_source_query_is_checked_branch_by_branch():
    combined = """
version: '1.1'
source: |-
  SELECT 'A' AS kasal_fact, f.`amount` AS `amount`, f.`date_key` AS `kasal_dim_key`
  FROM `c`.`s`.`src_fact` AS f
dimensions:
  - name: key
    expr: source.kasal_dim_key
measures:
  - name: amount
    expr: SUM(source.amount)
"""
    report = check_source_layer_references({"multi": combined}, LAYER)
    assert report["problems"]["multi"] == [
        "source query reads f.date_key, which src_fact does not have"
    ]


def test_a_view_with_unknown_columns_is_listed_unchecked():
    raw = GOOD.replace("c.s.src_dim", "c.s.src_raw")
    report = check_source_layer_references({"Fact": raw}, LAYER)
    assert report["problems"] == {}
    assert report["unchecked_sources"] == ["src_raw"]


def test_a_materialized_view_column_delta_refuses_is_named():
    layer = {
        "Sel": {
            "ddl": _ddl(
                "SELECT `Time Period` FROM VALUES ('MTD') AS _e(`Time Period`)",
                "src_sel",
            ),
            "error": None,
        }
    }
    report = check_source_layer_references({}, layer)
    assert report["source_layer"] and "Time Period" in report["source_layer"][0]
    plain = {
        "Sel": {**layer["Sel"], "ddl": layer["Sel"]["ddl"].replace("MATERIALIZED ", "")}
    }
    assert check_source_layer_references({}, plain)["source_layer"] == []
