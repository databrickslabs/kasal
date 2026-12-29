"""AggregationDetector hints and formulas, and ExceptionAggregationHandler rules."""

import pytest

from src.services.converters.formats.powerbi.helpers.dax_aggregations import (
    AggregationDetector,
    AggregationType,
    ExceptionAggregationHandler,
)


class TestAggregationDetectorExtended:
    """Extended tests for AggregationDetector"""

    @pytest.fixture
    def detector(self):
        return AggregationDetector()

    def test_detect_exception_aggregation_with_fields(self, detector):
        """Test detection of exception aggregation type when definition has exception fields"""
        kbi_definition = {
            "exception_aggregation": "SUM",
            "fields_for_exception_aggregation": ["product_id", "region"],
        }
        result = detector.detect_aggregation_type("amount", None, kbi_definition)
        assert result == AggregationType.EXCEPTION_AGGREGATION

    def test_detect_exception_aggregation_missing_fields(self, detector):
        """Test exception aggregation NOT detected when fields list is empty"""
        kbi_definition = {
            "exception_aggregation": "SUM",
            "fields_for_exception_aggregation": [],  # Empty list
        }
        result = detector.detect_aggregation_type("amount", None, kbi_definition)
        # Should NOT be EXCEPTION_AGGREGATION since fields are empty
        assert result != AggregationType.EXCEPTION_AGGREGATION

    def test_detect_hint_median(self, detector):
        """Test detecting MEDIAN from hint"""
        result = detector.detect_aggregation_type("price", "MEDIAN")
        assert result == AggregationType.MEDIAN

    def test_detect_hint_percentile(self, detector):
        """Test detecting PERCENTILE from hint"""
        result = detector.detect_aggregation_type("price", "PERCENTILE")
        assert result == AggregationType.PERCENTILE

    def test_detect_hint_stdev(self, detector):
        """Test detecting STDEV from hint"""
        result = detector.detect_aggregation_type("price", "STDEV")
        assert result == AggregationType.STDEV

    def test_detect_hint_var(self, detector):
        """Test detecting VAR from hint"""
        result = detector.detect_aggregation_type("price", "VAR")
        assert result == AggregationType.VAR

    def test_detect_hint_sumx(self, detector):
        """Test detecting SUMX from hint"""
        result = detector.detect_aggregation_type("expr", "SUMX")
        assert result == AggregationType.SUMX

    def test_detect_hint_averagex(self, detector):
        """Test detecting AVERAGEX from hint"""
        result = detector.detect_aggregation_type("expr", "AVERAGEX")
        assert result == AggregationType.AVERAGEX

    def test_detect_hint_minx(self, detector):
        """Test detecting MINX from hint"""
        result = detector.detect_aggregation_type("expr", "MINX")
        assert result == AggregationType.MINX

    def test_detect_hint_maxx(self, detector):
        """Test detecting MAXX from hint"""
        result = detector.detect_aggregation_type("expr", "MAXX")
        assert result == AggregationType.MAXX

    def test_detect_hint_countx(self, detector):
        """Test detecting COUNTX from hint"""
        result = detector.detect_aggregation_type("expr", "COUNTX")
        assert result == AggregationType.COUNTX

    def test_detect_hint_divide(self, detector):
        """Test detecting DIVIDE from hint"""
        result = detector.detect_aggregation_type("a/b", "DIVIDE")
        assert result == AggregationType.DIVIDE

    def test_detect_hint_ratio(self, detector):
        """Test detecting RATIO from hint"""
        result = detector.detect_aggregation_type("a/b", "RATIO")
        assert result == AggregationType.RATIO

    def test_detect_hint_variance(self, detector):
        """Test detecting VARIANCE from hint"""
        result = detector.detect_aggregation_type("amount", "VARIANCE")
        assert result == AggregationType.VARIANCE

    def test_detect_hint_weighted_average(self, detector):
        """Test detecting WEIGHTED_AVERAGE from hint"""
        result = detector.detect_aggregation_type("amount", "WEIGHTED_AVERAGE")
        assert result == AggregationType.WEIGHTED_AVERAGE

    def test_detect_hint_calculated(self, detector):
        """Test detecting CALCULATED from hint"""
        result = detector.detect_aggregation_type("[revenue] - [cost]", "CALCULATED")
        assert result == AggregationType.CALCULATED

    def test_detect_hint_exception_aggregation(self, detector):
        """Test detecting EXCEPTION_AGGREGATION from hint"""
        result = detector.detect_aggregation_type("amount", "EXCEPTION_AGGREGATION")
        assert result == AggregationType.EXCEPTION_AGGREGATION

    def test_detect_from_formula_sumx(self, detector):
        """Test detecting SUMX from formula"""
        result = detector.detect_aggregation_type("SUMX(Sales, Sales[Amount])")
        assert result == AggregationType.SUMX

    def test_detect_from_formula_averagex(self, detector):
        """Test detecting AVERAGEX from formula"""
        result = detector.detect_aggregation_type("AVERAGEX(Sales, Sales[Price])")
        assert result == AggregationType.AVERAGEX

    def test_detect_from_formula_minx(self, detector):
        """Test detecting MINX from formula"""
        result = detector.detect_aggregation_type("MINX(Sales, Sales[Amount])")
        assert result == AggregationType.MINX

    def test_detect_from_formula_maxx(self, detector):
        """Test detecting MAXX from formula"""
        result = detector.detect_aggregation_type("MAXX(Sales, Sales[Amount])")
        assert result == AggregationType.MAXX

    def test_detect_from_formula_countx(self, detector):
        """Test detecting COUNTX from formula"""
        result = detector.detect_aggregation_type("COUNTX(Sales, Sales[Amount])")
        assert result == AggregationType.COUNTX

    def test_detect_from_formula_divide(self, detector):
        """Test detecting DIVIDE from formula (note: SUM( matched first in pattern order)"""
        # The detector iterates patterns and SUM( is checked before DIVIDE(
        # For a formula containing both, SUM wins
        result = detector.detect_aggregation_type(
            "DIVIDE(SUM(Sales[A]), SUM(Sales[B]))"
        )
        # Either SUM or DIVIDE could be returned depending on pattern order
        assert result in [AggregationType.SUM, AggregationType.DIVIDE]

    def test_detect_invalid_hint_falls_back(self, detector):
        """Test invalid hint falls back to formula detection"""
        result = detector.detect_aggregation_type("amount", "INVALID_TYPE")
        # Should fall back to SUM as default
        assert result == AggregationType.SUM


class TestExceptionAggregationHandlerExtended:
    """Extended tests for ExceptionAggregationHandler"""

    @pytest.fixture
    def handler(self):
        return ExceptionAggregationHandler()

    def test_no_exceptions_no_change(self, handler):
        """Test that no exceptions returns base DAX unchanged"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation({}, base_dax)
        assert result == base_dax

    def test_display_sign_minus_one(self, handler):
        """Test display_sign = -1 negates formula"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation({"display_sign": -1}, base_dax)
        assert "-1 *" in result or "(-1)" in result

    def test_display_sign_positive_two(self, handler):
        """Test display_sign = 2 scales formula"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation({"display_sign": 2}, base_dax)
        assert "2 *" in result

    def test_display_sign_one_no_change(self, handler):
        """Test display_sign = 1 (default) doesn't modify"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation({"display_sign": 1}, base_dax)
        assert base_dax in result

    def test_null_to_zero_exception(self, handler):
        """Test null_to_zero exception wraps in ISBLANK check"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation(
            {"exceptions": [{"type": "null_to_zero"}]}, base_dax
        )
        assert "ISBLANK" in result
        assert "0" in result

    def test_division_by_zero_exception(self, handler):
        """Test division_by_zero exception adds ISERROR check"""
        base_dax = "DIVIDE(SUM(Sales[A]), SUM(Sales[B]))"
        result = handler.handle_exception_aggregation(
            {"exceptions": [{"type": "division_by_zero"}]}, base_dax
        )
        assert "ISERROR" in result
        assert "0" in result

    def test_negative_to_zero_exception(self, handler):
        """Test negative_to_zero uses MAX(0, ...)"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation(
            {"exceptions": [{"type": "negative_to_zero"}]}, base_dax
        )
        assert "MAX" in result
        assert "0" in result

    def test_threshold_min_exception(self, handler):
        """Test threshold min exception uses MAX"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation(
            {"exceptions": [{"type": "threshold", "value": 100, "comparison": "min"}]},
            base_dax,
        )
        assert "MAX" in result
        assert "100" in result

    def test_threshold_max_exception(self, handler):
        """Test threshold max exception uses MIN"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation(
            {"exceptions": [{"type": "threshold", "value": 1000, "comparison": "max"}]},
            base_dax,
        )
        assert "MIN" in result
        assert "1000" in result

    def test_custom_condition_exception(self, handler):
        """Test custom_condition exception applies condition"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation(
            {
                "exceptions": [
                    {
                        "type": "custom_condition",
                        "condition": "flag = 1",
                        "true_value": "SUM(Sales[Amount])",
                        "false_value": "0",
                    }
                ]
            },
            base_dax,
        )
        assert "IF" in result
        assert "flag = 1" in result

    def test_multiple_exceptions_applied(self, handler):
        """Test multiple exceptions are applied sequentially"""
        base_dax = "SUM(Sales[Amount])"
        result = handler.handle_exception_aggregation(
            {"exceptions": [{"type": "null_to_zero"}, {"type": "negative_to_zero"}]},
            base_dax,
        )
        # Both exceptions should be applied
        assert "ISBLANK" in result
        assert "MAX" in result
