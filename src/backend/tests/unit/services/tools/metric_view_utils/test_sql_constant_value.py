"""The value of a SQL expression of constants (``sql_constant_value.py``), NULL as SQL has it."""

import pytest

from src.services.tools.metric_view_utils.sql_constant_value import constant_value


@pytest.mark.parametrize(
    "text, value",
    [
        ("(1 - COALESCE(NULL / NULLIF(NULL, 0), 0))", 1.0),
        ("NULL / NULLIF(NULL, 0)", None),
        ("CASE WHEN NULLIF(NULL, 0) IS NULL THEN 0 ELSE NULL / NULL END", 0.0),
        (
            "CASE WHEN COALESCE(NULL, NULL) IS NOT NULL THEN (COALESCE(NULL, 0) - 1) END",
            None,
        ),
        ("ROUND(2.345, 2) * -1", -2.35),
        ("1 / 0", None),
        ("TRY_DIVIDE(4, 2) + ABS(-1)", 3.0),
        ("CASE WHEN 1 > 2 OR NULL = 1 THEN 1 ELSE 2 END", 2.0),
        ("NULLIF(100, 0)", 100.0),
    ],
)
def test_constant_value(text, value):
    assert constant_value(text) == value


@pytest.mark.parametrize("text", ["DATE_TRUNC('MONTH', NULL)", "1 +", "source.x", "(1"])
def test_what_it_cannot_read_raises(text):
    with pytest.raises(ValueError):
        constant_value(text)
