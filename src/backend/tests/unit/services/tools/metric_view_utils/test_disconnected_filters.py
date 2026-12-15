"""CALCULATE filters on a disconnected table's own columns (``disconnected_filters.py``).

Each condition becomes a ``WHERE`` over the table's rows, executed on SQLite against the rows
DAX would keep (text without regard to case, BLANK equal to "" and 0, never NULL).
"""

from __future__ import annotations

import re
import sqlite3

import pytest

from src.services.tools.metric_view_utils.disconnected_filters import (
    Refused,
    calculate_calls,
    where_sql,
)

ROWS = [
    # (flag, month)
    ("Current Date", 3),
    ("current date", 2),
    ("Yesterday", 3),
    ("", 1),
    (None, 1),
    ("Other", None),
]
COLUMNS = {"date_flag": "date_flag", "month": "month"}


def _where(*conditions: str) -> str:
    return where_sql(list(conditions), "Daily", COLUMNS.get, "t")


def _kept(*conditions: str) -> list[int]:
    """The indexes of the rows the WHERE keeps, on SQLite (Spark's casts in its words)."""
    sql = _where(*conditions)
    sql = re.sub(r"\bTRY_CAST\((.+?) AS DOUBLE\)", r"CAST(\1 AS REAL)", sql)
    sql = sql.replace(" AS STRING)", " AS TEXT)")
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE d (i, date_flag, month)")
    con.executemany(
        "INSERT INTO d VALUES (?, ?, ?)", [(i, *r) for i, r in enumerate(ROWS)]
    )
    rows = con.execute(f"SELECT i FROM d AS t WHERE {sql} ORDER BY i").fetchall()
    return [r[0] for r in rows]


@pytest.mark.parametrize(
    ("conditions", "kept"),
    [
        (['Daily[date_flag] = "Current Date"'], [0, 1]),  # no regard to case
        (['Daily[date_flag] <> "Current Date"'], [2, 3, 4, 5]),  # BLANK <> text
        (['Daily[date_flag] = ""'], [3, 4]),  # BLANK = ""
        (["Daily[date_flag] = BLANK()"], [4]),
        (["Daily[month] = 0"], [5]),  # BLANK = 0
        (["Daily[month] >= 2"], [0, 1, 2]),
        (["Daily[month] < 2"], [3, 4, 5]),  # BLANK is 0
        (['Daily[date_flag] IN {"yesterday", "OTHER"}'], [2, 5]),
        (['Daily[date_flag] = "Current Date" && Daily[month] = 3'], [0]),
        (['Daily[date_flag] = "Yesterday" || Daily[month] = 2'], [1, 2]),
        (
            ['AND(Daily[month] = 1, OR(Daily[date_flag] = "", Daily[month] = 9))'],
            [3, 4],
        ),
        (['KEEPFILTERS(Daily[date_flag] = "Other")'], [5]),
        (["FILTER(Daily, Daily[month] > 2)"], [0, 2]),
        (["FILTER(ALL('Daily'), Daily[month] > -1)"], [0, 1, 2, 3, 4, 5]),
        # Several filter arguments are ANDed.
        (["Daily[month] = 3", 'Daily[date_flag] <> "yesterday"'], [0]),
    ],
)
def test_conditions_keep_the_rows_dax_keeps(conditions, kept) -> None:
    assert _kept(*conditions) == kept


def test_text_is_compared_as_text_without_an_implicit_cast() -> None:
    assert _where('Daily[month] = "3"') == (
        "COALESCE(LOWER(CAST(t.`month` AS STRING)) = '3', FALSE)"
    )
    assert _where("Daily[date_flag] = 3") == (
        "COALESCE(TRY_CAST(t.`date_flag` AS DOUBLE) = 3, FALSE)"
    )


@pytest.mark.parametrize(
    ("condition", "reason"),
    [
        ('Other[flag] = "x"', "reads Other, another table"),
        ("Daily[month] = [Selected Month]", "reads the measure [Selected Month]"),
        ("Daily[month] <= TODAY()", "calls TODAY(), which depends on the query"),
        ("Daily[month] = SELECTEDVALUE(Pick[m])", "calls SELECTEDVALUE()"),
        ("Daily[month] = _var", "not a literal"),
        ("ISFILTERED(Daily[month])", "calls ISFILTERED()"),
        ('FILTER(Other, Other[x] = "y")', "iterates Other, another table"),
        ("Daily[missing] = 1", "reads missing, not a column of Daily"),
        ('Daily[date_flag] < "b"', "orders text"),
    ],
)
def test_anything_else_is_refused_with_the_reason(condition, reason) -> None:
    with pytest.raises(Refused, match=re.escape(reason)):
        _where(condition)


def test_calculate_calls() -> None:
    dax = 'DIVIDE([A], CALCULATE(MAX(Daily[month]), Daily[f] = "a, b", Daily[m] = 1))'
    (call,) = calculate_calls(dax)
    assert call.first == "MAX(Daily[month])"
    assert [f.strip() for f in call.filters] == ['Daily[f] = "a, b"', "Daily[m] = 1"]
    assert (
        dax[call.start : call.end].startswith("CALCULATE(") and dax[call.end - 1] == ")"
    )
