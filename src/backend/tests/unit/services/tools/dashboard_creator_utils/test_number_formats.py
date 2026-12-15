"""Metric-view measure formats -> Lakeview ``format`` objects: the mapping table, with unmapped
cases recorded as a reason (the caller keeps the Lakeview default)."""

import pytest

from src.services.tools.dashboard_creator_utils.number_formats import lakeview_format


def number(places=None, kind="max"):
    fmt = {"type": "number"}
    if places is not None:
        fmt["decimal_places"] = {"type": kind, "places": places}
    return fmt


@pytest.mark.parametrize(
    ("fmt", "expected"),
    [
        # integer, up to 0 decimals
        (
            number(0),
            {
                "type": "number-plain",
                "abbreviation": "none",
                "decimalPlaces": {"type": "max", "places": 0},
            },
        ),
        # fixed decimals
        (
            number(2, "exact"),
            {
                "type": "number-plain",
                "abbreviation": "none",
                "decimalPlaces": {"type": "exact", "places": 2},
            },
        ),
        # percent (the value is a fraction)
        (
            {"type": "percentage", "decimal_places": {"type": "exact", "places": 1}},
            {"type": "number-percent", "decimalPlaces": {"type": "exact", "places": 1}},
        ),
        # currency with its code
        (
            {
                "type": "currency",
                "currency_code": "EUR",
                "decimal_places": {"type": "exact", "places": 2},
            },
            {
                "type": "number-currency",
                "currencyCode": "EUR",
                "abbreviation": "none",
                "decimalPlaces": {"type": "exact", "places": 2},
            },
        ),
        (
            {"type": "currency", "currency_code": "CHF"},
            {"type": "number-currency", "currencyCode": "CHF", "abbreviation": "none"},
        ),
    ],
)
def test_mapped_formats(fmt, expected):
    assert lakeview_format(fmt) == (expected, "")


def test_compact_abbreviation_is_kept():
    obj, why = lakeview_format(number(1) | {"abbreviation": "compact"})
    assert why == ""
    assert obj == {
        "type": "number-plain",
        "abbreviation": "compact",
        "decimalPlaces": {"type": "max", "places": 1},
    }


def test_scientific_notation_is_unmapped():
    obj, why = lakeview_format(number(2) | {"abbreviation": "scientific"})
    assert obj is None and "scientific" in why


def test_hidden_group_separator_is_unmapped_with_a_reason():
    obj, why = lakeview_format(number(0) | {"hide_group_separator": True})
    assert obj is None and "group separator" in why


def test_byte_and_unknown_types_are_unmapped():
    obj, why = lakeview_format({"type": "byte"})
    assert obj is None and "byte" in why
    assert lakeview_format({"type": "date"})[0] is None


def test_currency_without_a_code_is_unmapped():
    obj, why = lakeview_format({"type": "currency"})
    assert obj is None and "currency_code" in why


def test_no_format_means_the_default_and_no_reason():
    assert lakeview_format(None) == (None, "")
    assert lakeview_format({}) == (None, "")
