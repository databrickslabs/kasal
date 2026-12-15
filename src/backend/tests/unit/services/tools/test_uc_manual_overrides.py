"""The generator's ``manual_overrides``: a window is one spec or a list of specs.

A to-date measure is generated with a LIST of specs (cumulative over the month, ``current``
over the year), so a user who pastes a generated measure back as an override must be accepted.
"""

import pytest

from src.services.tools.uc_metric_view_generator_utils.manual_overrides import (
    parse_manual_overrides,
)

_SPEC = {"order": "month_key", "range": "current", "offset": "-1 year"}
_TO_DATE = [
    {"order": "date_key", "range": "cumulative"},
    {"order": "year_key", "range": "current"},
]


def _override(window):
    return {"fact": [{"name": "m", "expr": "MEASURE(a)", "window": window}]}


class TestWindowShapes:
    def test_one_spec_mapping_is_accepted(self):
        parsed = parse_manual_overrides(_override(_SPEC))
        assert parsed["fact"][0]["window"] == _SPEC

    def test_a_list_of_specs_is_accepted(self):
        parsed = parse_manual_overrides(_override(_TO_DATE))
        assert parsed["fact"][0]["window"] == _TO_DATE

    def test_a_generated_to_date_measure_round_trips_from_json_text(self):
        import json

        text = json.dumps(_override(_TO_DATE))
        assert parse_manual_overrides(text)["fact"][0]["window"] == _TO_DATE

    def test_no_window_is_accepted(self):
        assert parse_manual_overrides({"fact": [{"name": "m", "expr": "x"}]})

    @pytest.mark.parametrize(
        "window",
        [
            "order=date_key",  # text is not a window
            ["date_key"],  # a list of non-mappings
            [{"order": "date_key", "range": "current"}, "x"],
            [],  # an empty list is no window at all
        ],
    )
    def test_a_window_that_is_neither_spec_nor_list_of_specs_is_refused(self, window):
        with pytest.raises(ValueError, match="'window'"):
            parse_manual_overrides(_override(window))


class TestSpecKeys:
    def test_order_and_range_are_required(self):
        with pytest.raises(ValueError, match="order"):
            parse_manual_overrides(_override({"range": "current"}))
        with pytest.raises(ValueError, match="range"):
            parse_manual_overrides(_override({"order": "date_key"}))

    def test_a_key_the_view_does_not_have_is_refused(self):
        with pytest.raises(ValueError, match="unknown"):
            parse_manual_overrides(
                _override({"order": "date_key", "range": "current", "orderby": "x"})
            )

    def test_the_second_spec_of_a_list_is_checked_too(self):
        with pytest.raises(ValueError, match="order"):
            parse_manual_overrides(
                _override(
                    [{"order": "date_key", "range": "cumulative"}, {"range": "current"}]
                )
            )

    def test_offset_and_semiadditive_are_optional_and_kept(self):
        spec = {"order": "d", "range": "current", "semiadditive": "last", "offset": -12}
        assert parse_manual_overrides(_override(spec))["fact"][0]["window"] == spec
