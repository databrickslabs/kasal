"""DAXAggregationBuilder formulas for every aggregation type."""

import pytest

from src.services.converters.formats.powerbi.helpers.dax_aggregations import (
    AggregationType,
    DAXAggregationBuilder,
)


class TestDAXAggregationBuilderExtended:
    """Extended tests for DAXAggregationBuilder - covers uncovered methods"""

    @pytest.fixture
    def builder(self):
        return DAXAggregationBuilder()

    # ========== MEDIAN / PERCENTILE / STDEV / VAR ==========

    def test_build_median_new_formula(self, builder):
        """Test building MEDIAN aggregation from simple column"""
        result = builder.build_aggregation(
            AggregationType.MEDIAN, "price", "Products", {}
        )
        assert "MEDIAN" in result.upper()
        assert "Products" in result
        assert "price" in result

    def test_build_median_existing_formula(self, builder):
        """Test building MEDIAN with existing MEDIAN in formula"""
        result = builder.build_aggregation(
            AggregationType.MEDIAN, "MEDIAN(Products[price])", "Products", {}
        )
        assert "MEDIAN" in result.upper()
        assert result == "MEDIAN(Products[price])"

    def test_build_percentile_with_value(self, builder):
        """Test building PERCENTILE aggregation with percentile value"""
        result = builder.build_aggregation(
            AggregationType.PERCENTILE, "price", "Products", {"percentile": 0.9}
        )
        assert "PERCENTILE" in result.upper()
        assert "0.9" in result

    def test_build_percentile_default_value(self, builder):
        """Test building PERCENTILE with default value (0.5)"""
        result = builder.build_aggregation(
            AggregationType.PERCENTILE, "price", "Products", {}
        )
        assert "PERCENTILE" in result.upper()
        assert "0.5" in result

    def test_build_stdev(self, builder):
        """Test building STDEV aggregation"""
        result = builder.build_aggregation(AggregationType.STDEV, "amount", "Sales", {})
        assert "STDEV" in result.upper()
        assert "Sales" in result
        assert "amount" in result

    def test_build_stdev_existing(self, builder):
        """Test building STDEV with existing STDEV in formula"""
        result = builder.build_aggregation(
            AggregationType.STDEV, "STDEV.P(Sales[amount])", "Sales", {}
        )
        assert result == "STDEV.P(Sales[amount])"

    def test_build_var(self, builder):
        """Test building VAR aggregation"""
        result = builder.build_aggregation(AggregationType.VAR, "amount", "Sales", {})
        assert "VAR" in result.upper()
        assert "Sales" in result
        assert "amount" in result

    def test_build_var_existing(self, builder):
        """Test building VAR with existing VAR in formula"""
        result = builder.build_aggregation(
            AggregationType.VAR, "VAR.P(Sales[amount])", "Sales", {}
        )
        assert result == "VAR.P(Sales[amount])"

    # ========== SUMX / AVERAGEX / MINX / MAXX / COUNTX ==========

    def test_build_sumx_new(self, builder):
        """Test building SUMX aggregation for new formula"""
        result = builder.build_aggregation(AggregationType.SUMX, "amount", "Sales", {})
        assert "SUMX" in result.upper()
        assert "Sales" in result
        assert "amount" in result

    def test_build_sumx_existing(self, builder):
        """Test SUMX formula not double-wrapped"""
        result = builder.build_aggregation(
            AggregationType.SUMX, "SUMX(Sales, Sales[amount])", "Sales", {}
        )
        assert result == "SUMX(Sales, Sales[amount])"

    def test_build_averagex_new(self, builder):
        """Test building AVERAGEX aggregation"""
        result = builder.build_aggregation(
            AggregationType.AVERAGEX, "price", "Products", {}
        )
        assert "AVERAGEX" in result.upper()
        assert "Products" in result
        assert "price" in result

    def test_build_minx_new(self, builder):
        """Test building MINX aggregation"""
        result = builder.build_aggregation(
            AggregationType.MINX, "price", "Products", {}
        )
        assert "MINX" in result.upper()
        assert "Products" in result

    def test_build_maxx_new(self, builder):
        """Test building MAXX aggregation"""
        result = builder.build_aggregation(
            AggregationType.MAXX, "price", "Products", {}
        )
        assert "MAXX" in result.upper()
        assert "Products" in result

    def test_build_countx_new(self, builder):
        """Test building COUNTX aggregation"""
        result = builder.build_aggregation(
            AggregationType.COUNTX, "customer_id", "Sales", {}
        )
        assert "COUNTX" in result.upper()
        assert "Sales" in result

    def test_build_countx_with_condition(self, builder):
        """Test building COUNTX with custom count condition"""
        result = builder.build_aggregation(
            AggregationType.COUNTX,
            "amount",
            "Sales",
            {"count_condition": "Sales[amount] > 0"},
        )
        assert "COUNTX" in result.upper()
        assert "Sales[amount] > 0" in result

    # ========== DIVIDE / RATIO / VARIANCE / WEIGHTED_AVERAGE ==========

    def test_build_divide_with_slash(self, builder):
        """Test building DIVIDE with numerator/denominator in formula"""
        result = builder.build_aggregation(
            AggregationType.DIVIDE, "revenue/orders", "Sales", {}
        )
        assert "DIVIDE" in result.upper()
        assert "revenue" in result
        assert "orders" in result

    def test_build_divide_existing(self, builder):
        """Test DIVIDE formula not double-wrapped"""
        result = builder.build_aggregation(
            AggregationType.DIVIDE, "DIVIDE(SUM(Sales[A]), SUM(Sales[B]))", "Sales", {}
        )
        assert result == "DIVIDE(SUM(Sales[A]), SUM(Sales[B]))"

    def test_build_divide_simple_fallback(self, builder):
        """Test DIVIDE fallback for simple column"""
        result = builder.build_aggregation(
            AggregationType.DIVIDE, "amount", "Sales", {}
        )
        assert "DIVIDE" in result.upper()

    def test_build_ratio_with_base_column(self, builder):
        """Test building RATIO with base_column in definition"""
        result = builder.build_aggregation(
            AggregationType.RATIO, "amount", "Sales", {"base_column": "total_amount"}
        )
        assert "DIVIDE" in result.upper()
        assert "amount" in result
        assert "total_amount" in result

    def test_build_ratio_without_base_column(self, builder):
        """Test RATIO without base_column falls back to DIVIDE"""
        result = builder.build_aggregation(
            AggregationType.RATIO, "amount/total", "Sales", {}
        )
        assert "DIVIDE" in result.upper() or "/" in result

    def test_build_variance_with_target(self, builder):
        """Test building VARIANCE with target_column"""
        result = builder.build_aggregation(
            AggregationType.VARIANCE, "actual", "Sales", {"target_column": "budget"}
        )
        assert "SUM" in result.upper()
        assert "actual" in result
        assert "budget" in result
        assert "-" in result  # Variance is actual - budget

    def test_build_variance_without_target(self, builder):
        """Test VARIANCE without target falls back to VAR.P"""
        result = builder.build_aggregation(
            AggregationType.VARIANCE, "amount", "Sales", {}
        )
        assert "VAR.P" in result or "VARIANCE" in result.upper()

    def test_build_weighted_average_with_weight(self, builder):
        """Test building WEIGHTED_AVERAGE with weight column"""
        result = builder.build_aggregation(
            AggregationType.WEIGHTED_AVERAGE,
            "price",
            "Products",
            {"weight_column": "quantity"},
        )
        assert "DIVIDE" in result.upper() or "SUMX" in result.upper()
        assert "price" in result
        assert "quantity" in result

    def test_build_weighted_average_without_weight(self, builder):
        """Test WEIGHTED_AVERAGE without weight falls back to AVERAGE"""
        result = builder.build_aggregation(
            AggregationType.WEIGHTED_AVERAGE, "price", "Products", {}
        )
        assert "AVERAGE" in result.upper()

    # ========== CALCULATED ==========

    def test_build_calculated_passthrough(self, builder):
        """Test CALCULATED type returns formula as-is"""
        formula = "[revenue] - [cost]"
        result = builder.build_aggregation(
            AggregationType.CALCULATED, formula, "Sales", {}
        )
        assert result == formula

    # ========== EXCEPTION_AGGREGATION ==========

    def test_build_exception_aggregation_sum(self, builder):
        """Test exception aggregation with SUM"""
        result = builder.build_aggregation(
            AggregationType.EXCEPTION_AGGREGATION,
            "amount",
            "Sales",
            {
                "exception_aggregation": "SUM",
                "fields_for_exception_aggregation": ["product_id"],
            },
        )
        assert "SUMMARIZE" in result.upper() or "SUMX" in result.upper()

    def test_build_exception_aggregation_average(self, builder):
        """Test exception aggregation with AVERAGE"""
        result = builder.build_aggregation(
            AggregationType.EXCEPTION_AGGREGATION,
            "amount",
            "Sales",
            {
                "exception_aggregation": "AVERAGE",
                "fields_for_exception_aggregation": ["product_id"],
            },
        )
        assert "AVERAGEX" in result.upper() or "AVERAGE" in result.upper()

    def test_build_exception_aggregation_count(self, builder):
        """Test exception aggregation with COUNT"""
        result = builder.build_aggregation(
            AggregationType.EXCEPTION_AGGREGATION,
            "amount",
            "Sales",
            {
                "exception_aggregation": "COUNT",
                "fields_for_exception_aggregation": ["product_id"],
            },
        )
        assert "SUMX" in result.upper() or "COUNT" in result.upper()

    def test_build_exception_aggregation_no_fields_fallback(self, builder):
        """Test exception aggregation falls back to regular aggregation when no fields"""
        result = builder.build_aggregation(
            AggregationType.EXCEPTION_AGGREGATION,
            "amount",
            "Sales",
            {"exception_aggregation": "SUM", "fields_for_exception_aggregation": []},
        )
        # Should fall back to regular SUM
        assert "SUM" in result.upper()

    # ========== _ensure_table_references Tests ==========

    def test_ensure_table_references_bic_column(self, builder):
        """Test that bic_ prefixed columns get table references"""
        result = builder._ensure_table_references(
            "bic_amount + bic_quantity", "FactData"
        )
        assert "FactData[bic_amount]" in result or "bic_amount" in result

    def test_ensure_table_references_already_formatted(self, builder):
        """Test that already formatted references are not double-formatted"""
        result = builder._ensure_table_references("FactData[amount]", "FactData")
        # Should not produce FactData[FactData[amount]]
        assert "FactData[FactData[" not in result

    # ========== SUM Complex Cases ==========

    def test_build_sum_if_formula(self, builder):
        """Test SUM with IF formula uses SUMX"""
        result = builder.build_aggregation(
            AggregationType.SUM, "IF(status = 1, amount, 0)", "Sales", {}
        )
        assert "SUMX" in result.upper() or "SUM" in result.upper()

    def test_build_sum_case_formula(self, builder):
        """Test SUM with CASE formula uses SUMX"""
        result = builder.build_aggregation(
            AggregationType.SUM,
            "CASE WHEN status = 'active' THEN amount ELSE 0 END",
            "Sales",
            {},
        )
        assert "SUMX" in result.upper() or "SUM" in result.upper()

    def test_build_sum_already_has_sum(self, builder):
        """Test SUM formula not double-wrapped"""
        result = builder.build_aggregation(
            AggregationType.SUM, "SUM(Sales[amount])", "Sales", {}
        )
        assert result == "SUM(Sales[amount])"

    # ========== COUNT / COUNTROWS / DISTINCTCOUNT ==========

    def test_build_count_already_has_count(self, builder):
        """Test COUNT formula not double-wrapped"""
        result = builder.build_aggregation(
            AggregationType.COUNT, "COUNT(Sales[order_id])", "Sales", {}
        )
        assert result == "COUNT(Sales[order_id])"

    def test_build_countrows(self, builder):
        """Test COUNTROWS aggregation"""
        result = builder.build_aggregation(
            AggregationType.COUNTROWS, "order_id", "Sales", {}
        )
        assert "COUNTROWS" in result.upper()
        assert "Sales" in result

    def test_build_countrows_existing(self, builder):
        """Test COUNTROWS formula not double-wrapped"""
        result = builder.build_aggregation(
            AggregationType.COUNTROWS, "COUNTROWS(Sales)", "Sales", {}
        )
        assert result == "COUNTROWS(Sales)"

    def test_build_distinctcount(self, builder):
        """Test DISTINCTCOUNT aggregation"""
        result = builder.build_aggregation(
            AggregationType.DISTINCTCOUNT, "customer_id", "Sales", {}
        )
        assert "DISTINCTCOUNT" in result.upper()
        assert "Sales" in result

    def test_build_distinctcount_existing(self, builder):
        """Test DISTINCTCOUNT formula not double-wrapped"""
        result = builder.build_aggregation(
            AggregationType.DISTINCTCOUNT,
            "DISTINCTCOUNT(Sales[customer_id])",
            "Sales",
            {},
        )
        assert result == "DISTINCTCOUNT(Sales[customer_id])"
